package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/spf13/cobra"

	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/runtime"
)

const startupDBRetryWindow = 20 * time.Second

func newRootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:           "miniacp",
		Short:         "Mini-ACP GPU task scheduling and Kubernetes control plane",
		SilenceUsage:  true,
		SilenceErrors: true,
	}

	root.AddCommand(
		newAPIServerCmd(),
		newSchedulerCmd(),
		newControllerManagerCmd(),
		newCheckInvariantsCmd(),
	)
	return root
}

func openCoordinatorWithRetry(
	ctx context.Context,
	databaseURL string,
	cfg coordinator.Config,
	logger *slog.Logger,
) (*coordinator.Coordinator, *pgxpool.Pool, error) {
	deadline := time.Now().Add(startupDBRetryWindow)
	for attempt := 1; ; attempt++ {
		coord, pool, err := runtime.OpenCoordinator(ctx, databaseURL, cfg)
		if err == nil {
			return coord, pool, nil
		}
		if ctx.Err() != nil || time.Now().After(deadline) {
			return nil, nil, err
		}
		if logger != nil && attempt == 1 {
			logger.Warn("waiting for postgresql readiness on startup", "err", err)
		}
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func resolveString(cmd *cobra.Command, flagName, envKey, current string) string {
	if cmd.Flags().Changed(flagName) {
		return current
	}
	if val, ok := os.LookupEnv(envKey); ok && strings.TrimSpace(val) != "" {
		return strings.TrimSpace(val)
	}
	return current
}

func resolveDuration(cmd *cobra.Command, flagName, envKey string, current time.Duration) (time.Duration, error) {
	if cmd.Flags().Changed(flagName) {
		return current, nil
	}
	val, ok := os.LookupEnv(envKey)
	if !ok || strings.TrimSpace(val) == "" {
		return current, nil
	}
	parsed, err := time.ParseDuration(strings.TrimSpace(val))
	if err != nil {
		return 0, fmt.Errorf("invalid %s duration %q: %w", envKey, val, err)
	}
	return parsed, nil
}

func resolveFloat64(cmd *cobra.Command, flagName, envKey string, current float64) (float64, error) {
	if cmd.Flags().Changed(flagName) {
		return current, nil
	}
	val, ok := os.LookupEnv(envKey)
	if !ok || strings.TrimSpace(val) == "" {
		return current, nil
	}
	parsed, err := strconv.ParseFloat(strings.TrimSpace(val), 64)
	if err != nil {
		return 0, fmt.Errorf("invalid %s float %q: %w", envKey, val, err)
	}
	return parsed, nil
}

func resolveInt(cmd *cobra.Command, flagName, envKey string, current int) (int, error) {
	if cmd.Flags().Changed(flagName) {
		return current, nil
	}
	val, ok := os.LookupEnv(envKey)
	if !ok || strings.TrimSpace(val) == "" {
		return current, nil
	}
	parsed, err := strconv.Atoi(strings.TrimSpace(val))
	if err != nil {
		return 0, fmt.Errorf("invalid %s integer %q: %w", envKey, val, err)
	}
	return parsed, nil
}

func resolveBool(cmd *cobra.Command, flagName, envKey string, current bool) (bool, error) {
	if cmd.Flags().Changed(flagName) {
		return current, nil
	}
	val, ok := os.LookupEnv(envKey)
	if !ok || strings.TrimSpace(val) == "" {
		return current, nil
	}
	parsed, err := strconv.ParseBool(strings.TrimSpace(val))
	if err != nil {
		return false, fmt.Errorf("invalid %s boolean %q: %w", envKey, val, err)
	}
	return parsed, nil
}

func runWithProbeServer(
	ctx context.Context,
	probeAddr string,
	probeHandler http.Handler,
	logger *slog.Logger,
	worker func(context.Context) error,
) error {
	ln, err := net.Listen("tcp", probeAddr)
	if err != nil {
		return fmt.Errorf("listen probe %s: %w", probeAddr, err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	probeErrCh := make(chan error, 1)
	go func() {
		err := runtime.ServeHTTPListener(runCtx, ln, probeHandler, logger)
		if err != nil {
			cancel()
		}
		probeErrCh <- err
	}()

	workerErr := worker(runCtx)
	cancel()
	probeErr := <-probeErrCh

	if workerErr != nil {
		return workerErr
	}
	return probeErr
}
