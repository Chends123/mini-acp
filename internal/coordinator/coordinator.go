package coordinator

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Chends123/mini-acp/internal/domain"
	"github.com/Chends123/mini-acp/internal/policy"
	"github.com/Chends123/mini-acp/migrations"
)

const (
	advisoryLockMigrate int64 = 1000
	advisoryLockState   int64 = 1001

	wakeChannelName = "miniacp_wake"
	wakePayloadBoth = "both"
)

type queryRower interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Coordinator is the sole owner of Mini-ACP's PostgreSQL tables, transactional state
// transitions, scheduling coordination, LISTEN/NOTIFY wakeups, and invariant verification.
type Coordinator struct {
	pool *pgxpool.Pool
	cfg  Config
}

// New runs embedded PostgreSQL migrations and returns a configured Coordinator.
func New(ctx context.Context, pool *pgxpool.Pool, cfg Config) (*Coordinator, error) {
	if pool == nil {
		return nil, fmt.Errorf("%w: postgres pool must not be nil", domain.ErrInvalidInput)
	}
	if err := Migrate(ctx, pool); err != nil {
		return nil, err
	}
	return &Coordinator{
		pool: pool,
		cfg:  normalizeConfig(cfg),
	}, nil
}

// Migrate applies any unapplied embedded SQL migrations sequentially inside a transaction
// serialized by advisory locks 1000 and 1001 so rolling replica startups neither race on
// DDL catalog entries nor deadlock with active RunScheduleOnce transactions.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return fmt.Errorf("%w: postgres pool must not be nil", domain.ErrInvalidInput)
	}

	entries, err := fs.Glob(migrations.FS, "*.sql")
	if err != nil {
		return fmt.Errorf("list embedded migrations: %w", err)
	}
	slices.Sort(entries)

	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin migration transaction: %w", err)
	}
	defer rollbackTx(tx)

	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", advisoryLockMigrate); err != nil {
		return fmt.Errorf("acquire migration advisory lock: %w", err)
	}
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", advisoryLockState); err != nil {
		return fmt.Errorf("acquire state advisory lock for migration: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version    TEXT PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
		)
	`); err != nil {
		return fmt.Errorf("ensure schema_migrations table: %w", err)
	}

	for _, name := range entries {
		var alreadyApplied bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)`, name).Scan(&alreadyApplied); err != nil {
			return fmt.Errorf("check migration %s status: %w", name, err)
		}
		if alreadyApplied {
			continue
		}

		rawSQL, err := fs.ReadFile(migrations.FS, name)
		if err != nil {
			return fmt.Errorf("read embedded migration %s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, string(rawSQL)); err != nil {
			return fmt.Errorf("execute migration %s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, name); err != nil {
			return fmt.Errorf("record migration %s: %w", name, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit migration transaction: %w", err)
	}
	return nil
}

// CheckReadiness verifies connectivity to PostgreSQL.
func (c *Coordinator) CheckReadiness(ctx context.Context) error {
	return c.pool.Ping(ctx)
}

func normalizeConfig(cfg Config) Config {
	if cfg.FallbackPollInterval <= 0 {
		cfg.FallbackPollInterval = DefaultFallbackPollInterval
	}
	if cfg.LockTimeout <= 0 {
		cfg.LockTimeout = DefaultLockTimeout
	}
	if cfg.WakeReconnectBase <= 0 {
		cfg.WakeReconnectBase = DefaultWakeReconnectBase
	}
	if math.IsNaN(cfg.Policy.PriorityStepSec) || math.IsInf(cfg.Policy.PriorityStepSec, 0) || cfg.Policy.PriorityStepSec <= 0 {
		cfg.Policy.PriorityStepSec = policy.DefaultPriorityStepSec
	}
	if cfg.Policy.MaxReservedPerTier <= 0 {
		cfg.Policy.MaxReservedPerTier = policy.DefaultMaxReservedPerTier
	}
	return cfg
}

func setLocalLockTimeout(ctx context.Context, tx pgx.Tx, timeout time.Duration) error {
	ms := timeout.Milliseconds()
	if ms < 1 {
		ms = 1
	}
	_, err := tx.Exec(ctx, "SELECT set_config('lock_timeout', $1, true)", fmt.Sprintf("%dms", ms))
	if err != nil {
		return fmt.Errorf("set local lock_timeout: %w", err)
	}
	return nil
}

// withStateLock executes fn inside a transaction holding blocking advisory lock 1001
// with SET LOCAL lock_timeout applied. If fn returns commit=false and err=nil, the
// transaction is rolled back without committing (for idempotent or fenced no-ops).
func (c *Coordinator) withStateLock(ctx context.Context, fn func(pgx.Tx) (bool, error)) error {
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin state transaction: %w", err)
	}
	defer rollbackTx(tx)

	if err := setLocalLockTimeout(ctx, tx, c.cfg.LockTimeout); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", advisoryLockState); err != nil {
		return fmt.Errorf("acquire state advisory lock: %w", err)
	}

	shouldCommit, err := fn(tx)
	if err != nil {
		return err
	}
	if !shouldCommit {
		return nil
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit state transaction: %w", err)
	}
	return nil
}

func (c *Coordinator) withReadOnlySnapshot(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := c.pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return fmt.Errorf("begin read-only snapshot transaction: %w", err)
	}
	defer rollbackTx(tx)

	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit read-only snapshot transaction: %w", err)
	}
	return nil
}

func rollbackTx(tx pgx.Tx) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := tx.Rollback(ctx)
	if err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		_ = err
	}
}

func notifyWake(ctx context.Context, tx pgx.Tx, payload string) error {
	if _, err := tx.Exec(ctx, "SELECT pg_notify($1, $2)", wakeChannelName, payload); err != nil {
		return fmt.Errorf("pg_notify %s (%s): %w", wakeChannelName, payload, err)
	}
	return nil
}

func queryNow(ctx context.Context, tx pgx.Tx) (time.Time, error) {
	var now time.Time
	if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return time.Time{}, fmt.Errorf("query postgres clock_timestamp(): %w", err)
	}
	return now, nil
}

func clampNotBefore(ts time.Time, bounds ...*time.Time) time.Time {
	out := ts
	for _, b := range bounds {
		if b != nil && out.Before(*b) {
			out = *b
		}
	}
	return out
}

func isCleanUTF8Text(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsRune(s, '\x00')
}

func int32SliceToInt(in []int32) []int {
	if len(in) == 0 {
		return []int{}
	}
	out := make([]int, len(in))
	for i, v := range in {
		out[i] = int(v)
	}
	return out
}

func pgUUIDToTaskIDPtr(u pgtype.UUID) (*domain.TaskID, error) {
	if !u.Valid {
		return nil, nil
	}
	id, err := domain.ParseTaskID(uuid.UUID(u.Bytes).String())
	if err != nil {
		return nil, err
	}
	return &id, nil
}

func nodeIDPtrFromString(raw *string) *domain.NodeID {
	if raw == nil {
		return nil
	}
	id := domain.NodeID(*raw)
	return &id
}

func nodeStatePtrFromString(raw *string) *domain.NodeState {
	if raw == nil {
		return nil
	}
	st := domain.NodeState(*raw)
	return &st
}
