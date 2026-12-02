package main

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/spf13/cobra"

	"github.com/Chends123/mini-acp/internal/apiserver"
	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/metrics"
	"github.com/Chends123/mini-acp/internal/policy"
	"github.com/Chends123/mini-acp/internal/runtime"
)

func newSchedulerCmd() *cobra.Command {
	var (
		databaseURL        string
		probeAddr          string
		priorityStepSec    float64
		maxReservedPerTier int
		pollInterval       time.Duration
	)

	cmd := &cobra.Command{
		Use:   "scheduler",
		Short: "Run the Mini-ACP GPU scheduling loop with /healthz, /readyz, and /metrics probes",
		RunE: func(cmd *cobra.Command, _ []string) error {
			var err error
			databaseURL = resolveString(cmd, "database-url", "DATABASE_URL", databaseURL)
			probeAddr = resolveString(cmd, "probe-addr", "PROBE_ADDR", probeAddr)
			if priorityStepSec, err = resolveFloat64(cmd, "priority-step-sec", "PRIORITY_STEP_SEC", priorityStepSec); err != nil {
				return err
			}
			if maxReservedPerTier, err = resolveInt(cmd, "max-reserved-per-tier", "MAX_RESERVED_PER_TIER", maxReservedPerTier); err != nil {
				return err
			}
			if pollInterval, err = resolveDuration(cmd, "poll-interval", "POLL_INTERVAL", pollInterval); err != nil {
				return err
			}

			if databaseURL == "" {
				return fmt.Errorf("--database-url or DATABASE_URL is required")
			}
			if math.IsNaN(priorityStepSec) || math.IsInf(priorityStepSec, 0) || priorityStepSec <= 0 {
				return fmt.Errorf("--priority-step-sec must be a finite number > 0")
			}
			if maxReservedPerTier <= 0 {
				return fmt.Errorf("--max-reserved-per-tier must be > 0")
			}
			if pollInterval <= 0 {
				return fmt.Errorf("--poll-interval must be > 0")
			}

			logger := slog.Default().With("component", "scheduler")
			ctx := cmd.Context()

			coord, pool, err := openCoordinatorWithRetry(ctx, databaseURL, coordinator.Config{
				Policy: policy.Config{
					PriorityStepSec:    priorityStepSec,
					MaxReservedPerTier: maxReservedPerTier,
				},
				FallbackPollInterval: pollInterval,
			}, logger)
			if err != nil {
				return err
			}
			defer pool.Close()

			reg := metrics.NewRegistry(coord)
			probeHandler := apiserver.NewProbeHandler(coord.CheckReadiness, reg)

			return runWithProbeServer(ctx, probeAddr, probeHandler, logger, func(runCtx context.Context) error {
				return runtime.RunSchedulerLoop(runCtx, coord, reg, logger)
			})
		},
	}

	cmd.Flags().StringVar(&databaseURL, "database-url", "", "PostgreSQL connection URL (env: DATABASE_URL)")
	cmd.Flags().StringVar(&probeAddr, "probe-addr", ":8081", "Probe and metrics HTTP listen address (env: PROBE_ADDR)")
	cmd.Flags().Float64Var(&priorityStepSec, "priority-step-sec", policy.DefaultPriorityStepSec, "Seconds of wait-time aging per priority tier (env: PRIORITY_STEP_SEC)")
	cmd.Flags().IntVar(&maxReservedPerTier, "max-reserved-per-tier", policy.DefaultMaxReservedPerTier, "Maximum simultaneous drain reservations per (flavor, total_gpus) tier (env: MAX_RESERVED_PER_TIER)")
	cmd.Flags().DurationVar(&pollInterval, "poll-interval", coordinator.DefaultFallbackPollInterval, "Fallback scheduler poll interval (env: POLL_INTERVAL)")
	return cmd
}
