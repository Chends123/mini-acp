// Package runtime provides shared process lifecycle helpers for Mini-ACP binaries,
// including PostgreSQL Coordinator bootstrap, graceful HTTP server execution, and the
// wake-driven scheduling loop. It does not import Kubernetes client-go.
package runtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/domain"
)

const (
	defaultReadHeaderTimeout = 10 * time.Second
	defaultReadTimeout       = 30 * time.Second
	defaultWriteTimeout      = 30 * time.Second
	defaultIdleTimeout       = 120 * time.Second
	defaultShutdownTimeout   = 10 * time.Second
)

// OpenCoordinator connects to PostgreSQL, applies embedded migrations, and returns
// a configured Coordinator alongside its pgxpool.Pool.
func OpenCoordinator(ctx context.Context, databaseURL string, cfg coordinator.Config) (*coordinator.Coordinator, *pgxpool.Pool, error) {
	dsn := strings.TrimSpace(databaseURL)
	if dsn == "" {
		return nil, nil, fmt.Errorf("%w: database URL must not be empty", domain.ErrInvalidInput)
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, nil, fmt.Errorf("create postgres pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, nil, fmt.Errorf("ping postgres: %w", err)
	}

	coord, err := coordinator.New(ctx, pool, cfg)
	if err != nil {
		pool.Close()
		return nil, nil, fmt.Errorf("initialize coordinator: %w", err)
	}
	return coord, pool, nil
}

// ListenAndServeHTTP binds addr synchronously, serves handler until ctx is canceled
// or the server fails, and performs a graceful shutdown on cancellation.
func ListenAndServeHTTP(ctx context.Context, addr string, handler http.Handler, logger *slog.Logger) error {
	if logger == nil {
		logger = slog.Default()
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	return ServeHTTPListener(ctx, ln, handler, logger)
}

// ServeHTTPListener serves handler on an already-bound net.Listener until ctx is
// canceled or an unexpected serve error occurs, then gracefully shuts down.
func ServeHTTPListener(ctx context.Context, ln net.Listener, handler http.Handler, logger *slog.Logger) error {
	if logger == nil {
		logger = slog.Default()
	}

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: defaultReadHeaderTimeout,
		ReadTimeout:       defaultReadTimeout,
		WriteTimeout:      defaultWriteTimeout,
		IdleTimeout:       defaultIdleTimeout,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("http server listening", "addr", ln.Addr().String())
		err := srv.Serve(ln)
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), defaultShutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			_ = srv.Close()
			return fmt.Errorf("shutdown http server: %w", err)
		}
		return <-errCh
	}
}
