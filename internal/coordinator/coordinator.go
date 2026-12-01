package coordinator

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Chends123/mini-acp/internal/domain"
	"github.com/Chends123/mini-acp/internal/policy"
	"github.com/Chends123/mini-acp/migrations"
)

const (
	advisoryLockMigrate int64 = 1000

	wakeChannelName = "miniacp_wake"
	wakePayloadBoth = "both"
)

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

// Migrate applies all embedded SQL migrations sequentially inside a transaction serialized
// by advisory lock 1000 so concurrent replica startups never race on DDL catalog entries.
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

	for _, name := range entries {
		rawSQL, err := fs.ReadFile(migrations.FS, name)
		if err != nil {
			return fmt.Errorf("read embedded migration %s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, string(rawSQL)); err != nil {
			return fmt.Errorf("execute migration %s: %w", name, err)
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

func rollbackTx(tx pgx.Tx) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := tx.Rollback(ctx)
	if err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		_ = err
	}
}
