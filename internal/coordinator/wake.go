package coordinator

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Chends123/mini-acp/internal/domain"
)

// SubscribeWake returns a coalesced buffered-1 wake channel fed by a dedicated PostgreSQL
// LISTEN miniacp_wake connection (with exponential reconnect backoff) and a fallback ticker.
// The returned channel closes once ctx is canceled and background listeners have exited.
func (c *Coordinator) SubscribeWake(ctx context.Context, target WakeTarget) (<-chan struct{}, error) {
	if !target.IsValid() {
		return nil, fmt.Errorf("%w: invalid wake target %q", domain.ErrInvalidInput, target)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	initialConn, err := c.connectAndListen(ctx)
	if err != nil {
		return nil, err
	}

	internalWake := make(chan struct{}, 1)
	listenerDone := make(chan struct{})
	outCh := make(chan struct{}, 1)

	go c.runWakeListener(ctx, target, initialConn, internalWake, listenerDone)
	go c.runWakeForwarder(ctx, internalWake, listenerDone, outCh)

	return outCh, nil
}

func (c *Coordinator) connectAndListen(ctx context.Context) (*pgx.Conn, error) {
	connCfg := c.pool.Config().ConnConfig.Copy()
	conn, err := pgx.ConnectConfig(ctx, connCfg)
	if err != nil {
		return nil, fmt.Errorf("connect wake listener: %w", err)
	}
	if _, err := conn.Exec(ctx, "LISTEN "+wakeChannelName); err != nil {
		closeConn(conn)
		return nil, fmt.Errorf("listen %s: %w", wakeChannelName, err)
	}
	return conn, nil
}

func (c *Coordinator) runWakeListener(
	ctx context.Context,
	target WakeTarget,
	conn *pgx.Conn,
	internalWake chan<- struct{},
	done chan<- struct{},
) {
	defer close(done)
	defer func() {
		if conn != nil {
			closeConn(conn)
		}
	}()

	backoff := c.cfg.WakeReconnectBase
	for {
		if ctx.Err() != nil {
			return
		}
		if conn == nil {
			var err error
			conn, err = c.connectAndListen(ctx)
			if err != nil {
				if !sleepWithContext(ctx, backoff) {
					return
				}
				backoff = nextReconnectBackoff(backoff)
				continue
			}
			backoff = c.cfg.WakeReconnectBase
			// Signal once after reconnect so notifications missed during outage are not dropped.
			signalCoalesced(internalWake)
		}

		notif, err := conn.WaitForNotification(ctx)
		if err != nil {
			closeConn(conn)
			conn = nil
			if ctx.Err() != nil {
				return
			}
			if !sleepWithContext(ctx, backoff) {
				return
			}
			backoff = nextReconnectBackoff(backoff)
			continue
		}

		if matchesWakeTarget(notif.Payload, target) {
			signalCoalesced(internalWake)
		}
	}
}

func (c *Coordinator) runWakeForwarder(
	ctx context.Context,
	internalWake <-chan struct{},
	listenerDone <-chan struct{},
	outCh chan<- struct{},
) {
	ticker := time.NewTicker(c.cfg.FallbackPollInterval)
	defer func() {
		ticker.Stop()
		<-listenerDone
		close(outCh)
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-internalWake:
			signalCoalesced(outCh)
			ticker.Reset(c.cfg.FallbackPollInterval)
		case <-ticker.C:
			signalCoalesced(outCh)
		}
	}
}

func matchesWakeTarget(payload string, target WakeTarget) bool {
	return payload == string(target) || payload == wakePayloadBoth
}

func signalCoalesced(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func nextReconnectBackoff(current time.Duration) time.Duration {
	next := current * 2
	if next > DefaultWakeReconnectMax {
		return DefaultWakeReconnectMax
	}
	return next
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func closeConn(conn *pgx.Conn) {
	if conn == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = conn.Close(ctx)
}
