// Package testpg provides an isolated PostgreSQL test harness for Mini-ACP
// integration and end-to-end tests. It uses TEST_DATABASE_URL when set, or
// manages a single ephemeral postgres:16-alpine Docker container per test binary.
package testpg

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Chends123/mini-acp/internal/coordinator"
)

// Harness owns either a configured TEST_DATABASE_URL or an ephemeral Docker PostgreSQL container.
type Harness struct {
	adminDSN    string
	containerID string
	dbCounter   atomic.Uint64
}

// NewHarness initializes a Harness from TEST_DATABASE_URL or starts an ephemeral Docker container.
func NewHarness() (*Harness, error) {
	if envDSN := strings.TrimSpace(os.Getenv("TEST_DATABASE_URL")); envDSN != "" {
		if err := waitForPostgres(envDSN, 15*time.Second); err != nil {
			return nil, fmt.Errorf("TEST_DATABASE_URL not ready: %w", err)
		}
		return &Harness{adminDSN: envDSN}, nil
	}

	containerID, dsn, err := startEphemeralPostgres()
	if err != nil {
		return nil, err
	}
	if err := waitForPostgres(dsn, 30*time.Second); err != nil {
		removeDockerContainer(containerID)
		return nil, fmt.Errorf("ephemeral postgres not ready: %w", err)
	}
	return &Harness{
		adminDSN:    dsn,
		containerID: containerID,
	}, nil
}

// Close stops and removes any ephemeral Docker container started by this Harness.
func (h *Harness) Close() {
	if h == nil || h.containerID == "" {
		return
	}
	removeDockerContainer(h.containerID)
	h.containerID = ""
}

// NewPool creates an isolated temporary database and returns a pgxpool.Pool whose cleanup
// drops the database automatically when the test finishes.
func (h *Harness) NewPool(t *testing.T, prefix string, maxConns int32) *pgxpool.Pool {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	dbName := fmt.Sprintf("miniacp_%s_%d_%d", prefix, os.Getpid(), h.dbCounter.Add(1))
	adminConn, err := pgx.Connect(ctx, h.adminDSN)
	if err != nil {
		t.Fatalf("connect admin db: %v", err)
	}
	if _, err := adminConn.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{dbName}.Sanitize()); err != nil {
		_ = adminConn.Close(ctx)
		t.Fatalf("create isolated test database %s: %v", dbName, err)
	}
	_ = adminConn.Close(ctx)

	poolCfg, err := pgxpool.ParseConfig(h.adminDSN)
	if err != nil {
		t.Fatalf("parse test dsn: %v", err)
	}
	poolCfg.ConnConfig.Database = dbName
	if maxConns > 0 {
		poolCfg.MaxConns = maxConns
	}

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		t.Fatalf("open test pool for %s: %v", dbName, err)
	}

	t.Cleanup(func() {
		pool.Close()
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanCancel()
		conn, err := pgx.Connect(cleanCtx, h.adminDSN)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close(cleanCtx) }()
		_, _ = conn.Exec(
			cleanCtx,
			`SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()`,
			dbName,
		)
		_, _ = conn.Exec(cleanCtx, "DROP DATABASE IF EXISTS "+pgx.Identifier{dbName}.Sanitize())
	})

	return pool
}

// NewCoordinator initializes a migrated Coordinator backed by an isolated temporary database.
func (h *Harness) NewCoordinator(t *testing.T, prefix string, cfg coordinator.Config) (*coordinator.Coordinator, *pgxpool.Pool) {
	t.Helper()
	pool := h.NewPool(t, prefix, 20)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coord, err := coordinator.New(ctx, pool, cfg)
	if err != nil {
		t.Fatalf("coordinator.New: %v", err)
	}
	return coord, pool
}

func startEphemeralPostgres() (string, string, error) {
	runCmd := exec.Command(
		"docker", "run", "-d", "--rm",
		"-e", "POSTGRES_USER=postgres",
		"-e", "POSTGRES_PASSWORD=postgres",
		"-e", "POSTGRES_DB=miniacp",
		"-p", "127.0.0.1::5432",
		"postgres:16-alpine",
		"postgres", "-c", "max_connections=300",
	)
	out, err := runCmd.CombinedOutput()
	if err != nil {
		return "", "", fmt.Errorf("docker run postgres failed: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	containerID := strings.TrimSpace(string(out))

	//nolint:gosec // containerID comes directly from our own docker run invocation above.
	portCmd := exec.Command("docker", "port", containerID, "5432/tcp")
	portOut, err := portCmd.CombinedOutput()
	if err != nil {
		removeDockerContainer(containerID)
		return "", "", fmt.Errorf("docker port failed: %w (%s)", err, strings.TrimSpace(string(portOut)))
	}
	line := strings.Split(strings.TrimSpace(string(portOut)), "\n")[0]
	_, port, err := net.SplitHostPort(strings.TrimSpace(line))
	if err != nil {
		removeDockerContainer(containerID)
		return "", "", fmt.Errorf("parse docker port %q: %w", line, err)
	}
	dsn := fmt.Sprintf("postgres://postgres:postgres@127.0.0.1:%s/miniacp?sslmode=disable", port)
	return containerID, dsn, nil
}

func removeDockerContainer(containerID string) {
	if containerID == "" {
		return
	}
	//nolint:gosec // containerID was returned by our own docker run invocation.
	_ = exec.Command("docker", "rm", "-f", containerID).Run()
}

func waitForPostgres(dsn string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		conn, err := pgx.Connect(ctx, dsn)
		if err == nil {
			err = conn.Ping(ctx)
			_ = conn.Close(ctx)
		}
		cancel()
		if err == nil {
			return nil
		}
		lastErr = err
		time.Sleep(150 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for postgres after %s: %w", timeout, lastErr)
}
