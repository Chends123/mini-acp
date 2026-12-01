package runtime

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/domain"
	"github.com/Chends123/mini-acp/internal/metrics"
)

// DefaultScheduleTickTimeout bounds a single RunScheduleOnce call so a wedged or
// half-open PostgreSQL TCP socket fails cleanly rather than stalling the loop indefinitely.
const DefaultScheduleTickTimeout = 10 * time.Second

// RunSchedulerLoop subscribes to scheduler wake notifications, runs one immediate
// RunScheduleOnce pass on boot, and then runs a scheduling pass on each wake or
// fallback poll tick until ctx is canceled.
func RunSchedulerLoop(
	ctx context.Context,
	coord *coordinator.Coordinator,
	reg *metrics.Registry,
	logger *slog.Logger,
) error {
	return RunSchedulerLoopWithTimeout(ctx, coord, reg, logger, DefaultScheduleTickTimeout)
}

// RunSchedulerLoopWithTimeout behaves like RunSchedulerLoop with a custom per-tick timeout.
func RunSchedulerLoopWithTimeout(
	ctx context.Context,
	coord *coordinator.Coordinator,
	reg *metrics.Registry,
	logger *slog.Logger,
	tickTimeout time.Duration,
) error {
	if coord == nil {
		return fmt.Errorf("%w: coordinator must not be nil", domain.ErrInvalidInput)
	}
	if logger == nil {
		logger = slog.Default()
	}
	if tickTimeout <= 0 {
		tickTimeout = DefaultScheduleTickTimeout
	}

	wakeCh, err := coord.SubscribeWake(ctx, coordinator.WakeScheduler)
	if err != nil {
		if isContextDone(ctx) {
			return nil
		}
		return fmt.Errorf("subscribe scheduler wake: %w", err)
	}

	// Execute an immediate scheduling pass on boot after subscribing so no wake signal is missed.
	runScheduleTick(ctx, coord, reg, logger, tickTimeout)

	for {
		select {
		case <-ctx.Done():
			return nil
		case _, ok := <-wakeCh:
			if !ok {
				return nil
			}
			runScheduleTick(ctx, coord, reg, logger, tickTimeout)
		}
	}
}

func runScheduleTick(
	ctx context.Context,
	coord *coordinator.Coordinator,
	reg *metrics.Registry,
	logger *slog.Logger,
	tickTimeout time.Duration,
) {
	if ctx.Err() != nil {
		return
	}
	tickCtx, cancel := context.WithTimeout(ctx, tickTimeout)
	defer cancel()

	start := time.Now()
	placed, err := coord.RunScheduleOnce(tickCtx)
	duration := time.Since(start)
	if err != nil && ctx.Err() != nil {
		return
	}
	reg.ObserveScheduleRun(placed, duration, err)
	if err != nil {
		logger.Error("scheduler tick failed", "duration", duration, "err", err)
		return
	}
	if placed > 0 {
		logger.Info("scheduler placed tasks", "placed", placed, "duration", duration)
	}
}

func isContextDone(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return true
	default:
		return false
	}
}
