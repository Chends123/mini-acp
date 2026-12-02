package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRootCommandHelpAndSubcommands(t *testing.T) {
	t.Parallel()

	cmd := newRootCmd()
	var buf bytes.Buffer
	cmd.SetOut(&buf)
	cmd.SetErr(&buf)
	cmd.SetArgs([]string{"--help"})

	if err := cmd.Execute(); err != nil {
		t.Fatalf("execute --help: %v", err)
	}
	out := buf.String()
	for _, sub := range []string{"api-server", "scheduler", "controller-manager", "check-invariants"} {
		if !strings.Contains(out, sub) {
			t.Fatalf("expected --help output to mention %q, got:\n%s", sub, out)
		}
	}
}

func TestSubcommandsRequireDatabaseURLAndValidateEnv(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	t.Setenv("POLL_INTERVAL", "")
	t.Setenv("ENABLE_LEADER_ELECTION", "")

	for _, sub := range []string{"api-server", "scheduler", "controller-manager", "check-invariants"} {
		cmd := newRootCmd()
		cmd.SetArgs([]string{sub})
		err := cmd.ExecuteContext(context.Background())
		if err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
			t.Fatalf("expected missing DATABASE_URL error for %s, got %v", sub, err)
		}
	}

	// Malformed env var must be rejected cleanly.
	t.Setenv("POLL_INTERVAL", "not-a-duration")
	cmd := newRootCmd()
	cmd.SetArgs([]string{"scheduler", "--database-url", "postgres://localhost/test"})
	err := cmd.ExecuteContext(context.Background())
	if err == nil || !strings.Contains(err.Error(), "POLL_INTERVAL") {
		t.Fatalf("expected POLL_INTERVAL parse error, got %v", err)
	}

	// Malformed boolean env var on controller-manager must be rejected cleanly.
	t.Setenv("ENABLE_LEADER_ELECTION", "definitely-not-bool")
	cmd = newRootCmd()
	cmd.SetArgs([]string{"controller-manager", "--database-url", "postgres://localhost/test"})
	err = cmd.ExecuteContext(context.Background())
	if err == nil || !strings.Contains(err.Error(), "ENABLE_LEADER_ELECTION") {
		t.Fatalf("expected ENABLE_LEADER_ELECTION parse error, got %v", err)
	}
	t.Setenv("ENABLE_LEADER_ELECTION", "")

	// Non-finite --priority-step-sec (NaN / +Inf) on scheduler must be rejected cleanly.
	for _, badVal := range []string{"NaN", "+Inf", "-Inf", "0", "-5"} {
		cmd = newRootCmd()
		cmd.SetArgs([]string{"scheduler", "--database-url", "postgres://localhost/test", "--poll-interval", "100ms", "--priority-step-sec", badVal})
		if err := cmd.ExecuteContext(context.Background()); err == nil || !strings.Contains(err.Error(), "--priority-step-sec") {
			t.Fatalf("expected --priority-step-sec error for %q, got %v", badVal, err)
		}
	}

	// Non-positive --max-reserved-per-tier on controller-manager must be rejected cleanly.
	cmd = newRootCmd()
	cmd.SetArgs([]string{"controller-manager", "--database-url", "postgres://localhost/test", "--max-reserved-per-tier", "0"})
	if err := cmd.ExecuteContext(context.Background()); err == nil || !strings.Contains(err.Error(), "--max-reserved-per-tier") {
		t.Fatalf("expected --max-reserved-per-tier error, got %v", err)
	}
}

func TestResolveHelpersPrecedence(t *testing.T) {
	t.Setenv("TEST_STR", "from-env")
	t.Setenv("TEST_DUR", "250ms")
	t.Setenv("TEST_FLT", "12.5")
	t.Setenv("TEST_INT", "4")
	t.Setenv("TEST_BOOL", "false")

	cmd := newSchedulerCmd()
	if got := resolveString(cmd, "probe-addr", "TEST_STR", ":8081"); got != "from-env" {
		t.Fatalf("expected from-env, got %q", got)
	}
	if got, err := resolveDuration(cmd, "poll-interval", "TEST_DUR", 500*time.Millisecond); err != nil || got != 250*time.Millisecond {
		t.Fatalf("expected 250ms, got %v err=%v", got, err)
	}
	if got, err := resolveFloat64(cmd, "priority-step-sec", "TEST_FLT", 60.0); err != nil || got != 12.5 {
		t.Fatalf("expected 12.5, got %v err=%v", got, err)
	}
	if got, err := resolveInt(cmd, "max-reserved-per-tier", "TEST_INT", 1); err != nil || got != 4 {
		t.Fatalf("expected 4, got %v err=%v", got, err)
	}

	cmCmd := newControllerManagerCmd()
	if got, err := resolveBool(cmCmd, "enable-leader-election", "TEST_BOOL", true); err != nil || got {
		t.Fatalf("expected false, got %v err=%v", got, err)
	}

	// Explicit CLI flag overrides env var.
	if err := cmd.Flags().Set("probe-addr", ":9999"); err != nil {
		t.Fatalf("set flag: %v", err)
	}
	if got := resolveString(cmd, "probe-addr", "TEST_STR", ":9999"); got != ":9999" {
		t.Fatalf("expected CLI override :9999, got %q", got)
	}
}

func TestBuildKubeConfigErrorsAndPathList(t *testing.T) {
	t.Parallel()

	if _, err := buildKubeConfig("/nonexistent/path/to/kubeconfig"); err == nil {
		t.Fatalf("expected error for missing kubeconfig file")
	}

	dir := t.TempDir()
	kc1 := filepath.Join(dir, "kc1.yaml")
	kc2 := filepath.Join(dir, "kc2.yaml")
	minimalKubeconfig := `apiVersion: v1
kind: Config
clusters:
- name: kwok
  cluster:
    server: https://127.0.0.1:6443
contexts:
- name: kwok
  context:
    cluster: kwok
    user: kwok
current-context: kwok
users:
- name: kwok
  user:
    token: test-token
`
	if err := os.WriteFile(kc1, []byte(minimalKubeconfig), 0o600); err != nil {
		t.Fatalf("write kc1: %v", err)
	}
	if err := os.WriteFile(kc2, []byte("apiVersion: v1\nkind: Config\n"), 0o600); err != nil {
		t.Fatalf("write kc2: %v", err)
	}

	listVal := kc1 + string(filepath.ListSeparator) + kc2
	restCfg, err := buildKubeConfig(listVal)
	if err != nil {
		t.Fatalf("expected colon-separated kubeconfig list to load cleanly, got %v", err)
	}
	if restCfg.Host != "https://127.0.0.1:6443" {
		t.Fatalf("expected server https://127.0.0.1:6443, got %q", restCfg.Host)
	}
}

func TestRunWithProbeServerGracefulShutdown(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	errCh := make(chan error, 1)

	go func() {
		errCh <- runWithProbeServer(
			ctx,
			"127.0.0.1:0",
			http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
			}),
			slog.New(slog.NewTextHandler(io.Discard, nil)),
			func(runCtx context.Context) error {
				close(started)
				<-runCtx.Done()
				return nil
			},
		)
	}()

	<-started
	cancel()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("runWithProbeServer returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for runWithProbeServer shutdown")
	}
}
