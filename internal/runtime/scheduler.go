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

// RunSchedulerLoop subscribes to scheduler wake notifications, runs one immediate
// RunScheduleOnce pass on boot, and then runs a scheduling pass on each wake or
// fallback poll tick until ctx is canceled.
func RunSchedulerLoop(
	ctx context.Context,
	coord *coordinator.Coordinator,
	reg *metrics.Registry,
	logger *slog.Logger,
) error {
	if coord == nil {
		return fmt.Errorf("%w: coordinator must not be nil", domain.ErrInvalidInput)
	}
	if logger == nil {
		logger = slog.Default()
	}

	wakeCh, err := coord.SubscribeWake(ctx, coordinator.WakeScheduler)
	if err != nil {
		if isContextDone(ctx) {
			return nil
		}
		return fmt.Errorf("subscribe scheduler wake: %w", err)
	}

	// Execute an immediate scheduling pass on boot after subscribing so no wake signal is missed.
	runScheduleTick(ctx, coord, reg, logger)

	for {
		select {
		case <-ctx.Done():
			return nil
		case _, ok := <-wakeCh:
			if !ok {
				return nil
			}
			runScheduleTick(ctx, coord, reg, logger)
		}
	}
}

func runScheduleTick(
	ctx context.Context,
	coord *coordinator.Coordinator,
	reg *metrics.Registry,
	logger *slog.Logger,
) {
	if ctx.Err() != nil {
		return
	}
	start := time.Now()
	placed, err := coord.RunScheduleOnce(ctx)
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
