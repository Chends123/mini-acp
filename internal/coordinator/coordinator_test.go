package coordinator_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/domain"
)

var (
	testAdminDSN  string
	testDBCounter atomic.Uint64
)

func TestMain(m *testing.M) {
	os.Exit(runTests(m))
}

func runTests(m *testing.M) int {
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
		return "", "", fmt.Errorf("docker run failed: %w (%s)", err, strings.TrimSpace(string(out)))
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

func newIsolatedPool(t *testing.T, maxConns int32) *pgxpool.Pool {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	dbName := fmt.Sprintf("miniacp_test_%d_%d", os.Getpid(), testDBCounter.Add(1))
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

	return pool
}

func newTestCoordinator(t *testing.T, cfg coordinator.Config) (*coordinator.Coordinator, *pgxpool.Pool) {
	t.Helper()
	pool := newIsolatedPool(t, 20)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	coord, err := coordinator.New(ctx, pool, cfg)
	if err != nil {
		t.Fatalf("coordinator.New: %v", err)
	}
	return coord, pool
}

func TestMigrateConcurrentAndReadiness(t *testing.T) {
	pool := newIsolatedPool(t, 24)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Nil pool must fail cleanly.
	if err := coordinator.Migrate(ctx, nil); err == nil {
		t.Fatalf("expected error for nil pool in Migrate")
	}
	if _, err := coordinator.New(ctx, nil, coordinator.Config{}); err == nil {
		t.Fatalf("expected error for nil pool in New")
	}

	// Simulate 16 concurrent replicas invoking Migrate simultaneously at startup.
	const replicas = 16
	errs := make(chan error, replicas)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < replicas; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- coordinator.Migrate(ctx, pool)
		}()
	}
	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Migrate failed: %v", err)
		}
	}

	coord, err := coordinator.New(ctx, pool, coordinator.Config{})
	if err != nil {
		t.Fatalf("coordinator.New after Migrate: %v", err)
	}
	if err := coord.CheckReadiness(ctx); err != nil {
		t.Fatalf("CheckReadiness: %v", err)
	}
}

func TestSubscribeWakeNotifyCoalescingAndFallback(t *testing.T) {
	coord, pool := newTestCoordinator(t, coordinator.Config{
		FallbackPollInterval: 500 * time.Millisecond,
		WakeReconnectBase:    15 * time.Millisecond,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if _, err := coord.SubscribeWake(ctx, coordinator.WakeTarget("invalid")); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for invalid target, got %v", err)
	}

	schedWake, err := coord.SubscribeWake(ctx, coordinator.WakeScheduler)
	if err != nil {
		t.Fatalf("SubscribeWake(sched): %v", err)
	}
	k8sWake, err := coord.SubscribeWake(ctx, coordinator.WakeK8s)
	if err != nil {
		t.Fatalf("SubscribeWake(k8s): %v", err)
	}

	// Send 'sched': schedWake must fire in < 100ms, k8sWake must not fire immediately.
	t0 := time.Now()
	if _, err := pool.Exec(ctx, "SELECT pg_notify('miniacp_wake', 'sched')"); err != nil {
		t.Fatalf("pg_notify sched: %v", err)
	}
	select {
	case <-schedWake:
		if elapsed := time.Since(t0); elapsed >= 100*time.Millisecond {
			t.Fatalf("sched wakeup took %s, expected < 100ms", elapsed)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatalf("timed out waiting for sched wakeup")
	}

	select {
	case <-k8sWake:
		t.Fatalf("unexpected k8s wakeup for sched-only notification")
	case <-time.After(40 * time.Millisecond):
	}

	// Burst 100 'both' notifications while nobody reads -> must coalesce into 1 signal.
	for i := 0; i < 100; i++ {
		if _, err := pool.Exec(ctx, "SELECT pg_notify('miniacp_wake', 'both')"); err != nil {
			t.Fatalf("burst pg_notify %d: %v", i, err)
		}
	}
	// Give listener goroutine a brief moment to ingest all notifications.
	time.Sleep(40 * time.Millisecond)

	for name, ch := range map[string]<-chan struct{}{"sched": schedWake, "k8s": k8sWake} {
		select {
		case <-ch:
		case <-time.After(100 * time.Millisecond):
			t.Fatalf("%s did not receive coalesced wakeup", name)
		}
		select {
		case <-ch:
			t.Fatalf("%s received uncoalesced duplicate wakeup", name)
		default:
		}
	}

	// Kill backend connections running LISTEN and verify auto-reconnect + notification recovery.
	_, err = pool.Exec(ctx, `
		SELECT pg_terminate_backend(pid)
		FROM pg_stat_activity
		WHERE datname = current_database()
		  AND pid <> pg_backend_pid()
		  AND query ILIKE 'LISTEN%'
	`)
	if err != nil {
		t.Fatalf("terminate listener backend: %v", err)
	}
	// Reconnect emits a recovery signal; drain it, then verify a fresh NOTIFY works in < 100ms.
	select {
	case <-schedWake:
	case <-time.After(400 * time.Millisecond):
		t.Fatalf("expected recovery wakeup after listener disconnect")
	}
	// Drain any extra signal settled during reconnect.
	time.Sleep(30 * time.Millisecond)
	select {
	case <-schedWake:
	default:
	}

	t1 := time.Now()
	if _, err := pool.Exec(ctx, "SELECT pg_notify('miniacp_wake', 'sched')"); err != nil {
		t.Fatalf("pg_notify after reconnect: %v", err)
	}
	select {
	case <-schedWake:
		if elapsed := time.Since(t1); elapsed >= 150*time.Millisecond {
			t.Fatalf("post-reconnect wakeup took %s, expected < 150ms", elapsed)
		}
	case <-time.After(150 * time.Millisecond):
		t.Fatalf("timed out waiting for post-reconnect wakeup")
	}

	// Verify fallback ticker wakes even with zero NOTIFY events.
	fastCoord, _ := newTestCoordinator(t, coordinator.Config{
		FallbackPollInterval: 40 * time.Millisecond,
	})
	fbCtx, fbCancel := context.WithCancel(context.Background())
	defer fbCancel()
	fbCh, err := fastCoord.SubscribeWake(fbCtx, coordinator.WakeScheduler)
	if err != nil {
		t.Fatalf("SubscribeWake fallback: %v", err)
	}
	select {
	case <-fbCh:
	case <-time.After(200 * time.Millisecond):
		t.Fatalf("fallback ticker did not fire within 200ms")
	}

	// Canceling context closes the wake channel cleanly.
	fbCancel()
	select {
	case _, ok := <-fbCh:
		if ok {
			// Might drain one buffered tick before close; wait for close.
			select {
			case _, ok2 := <-fbCh:
				if ok2 {
					t.Fatalf("expected wake channel to close after context cancel")
				}
			case <-time.After(500 * time.Millisecond):
				t.Fatalf("wake channel did not close after context cancel")
			}
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("wake channel did not close after context cancel")
	}
}
