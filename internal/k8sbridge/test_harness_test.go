package k8sbridge_test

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

var (
	testAdminDSN  string
	testDBCounter atomic.Uint64
)

func TestMain(m *testing.M) {
	os.Exit(runTestSuite(m))
}

func runTestSuite(m *testing.M) int {
	if envDSN := strings.TrimSpace(os.Getenv("TEST_DATABASE_URL")); envDSN != "" {
		testAdminDSN = envDSN
		if err := waitForPostgres(testAdminDSN, 15*time.Second); err != nil {
			fmt.Fprintf(os.Stderr, "TEST_DATABASE_URL not ready: %v\n", err)
			return 1
		}
		return m.Run()
	}

	containerID, dsn, err := startEphemeralPostgres()
	if err != nil {
		fmt.Fprintf(os.Stderr, "start ephemeral postgres: %v\n", err)
		return 1
	}
	defer removeDockerContainer(containerID)

	testAdminDSN = dsn
	if err := waitForPostgres(testAdminDSN, 30*time.Second); err != nil {
		fmt.Fprintf(os.Stderr, "ephemeral postgres not ready: %v\n", err)
		return 1
	}
	return m.Run()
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

	//nolint:gosec // containerID comes from the ephemeral docker container started above.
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

func newTestCoordinator(t *testing.T) *coordinator.Coordinator {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	dbName := fmt.Sprintf("miniacp_k8sbridge_%d_%d", os.Getpid(), testDBCounter.Add(1))
	adminConn, err := pgx.Connect(ctx, testAdminDSN)
	if err != nil {
		t.Fatalf("connect admin db: %v", err)
	}
	if _, err := adminConn.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{dbName}.Sanitize()); err != nil {
		_ = adminConn.Close(ctx)
		t.Fatalf("create isolated test database %s: %v", dbName, err)
	}
	_ = adminConn.Close(ctx)

	poolCfg, err := pgxpool.ParseConfig(testAdminDSN)
	if err != nil {
		t.Fatalf("parse test dsn: %v", err)
	}
	poolCfg.ConnConfig.Database = dbName
	poolCfg.MaxConns = 20

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		t.Fatalf("open test pool for %s: %v", dbName, err)
	}

	t.Cleanup(func() {
		pool.Close()
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanCancel()
		conn, err := pgx.Connect(cleanCtx, testAdminDSN)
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

	coord, err := coordinator.New(ctx, pool, coordinator.Config{
		FallbackPollInterval: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("coordinator.New: %v", err)
	}
	return coord
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for: %s", timeout, desc)
}
