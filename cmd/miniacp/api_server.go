package main

import (
	"fmt"
	"log/slog"

	"github.com/spf13/cobra"

	"github.com/Chends123/mini-acp/internal/apiserver"
	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/metrics"
	"github.com/Chends123/mini-acp/internal/runtime"
)

func newAPIServerCmd() *cobra.Command {
	var (
		databaseURL string
		httpAddr    string
		corsOrigin  string
	)

	cmd := &cobra.Command{
		Use:   "api-server",
		Short: "Run the stateless Mini-ACP REST API, probe, and Prometheus metrics server",
		RunE: func(cmd *cobra.Command, _ []string) error {
			databaseURL = resolveString(cmd, "database-url", "DATABASE_URL", databaseURL)
			httpAddr = resolveString(cmd, "http-addr", "HTTP_ADDR", httpAddr)
			corsOrigin = resolveString(cmd, "cors-origin", "CORS_ORIGIN", corsOrigin)

			if databaseURL == "" {
				return fmt.Errorf("--database-url or DATABASE_URL is required")
			}

			logger := slog.Default().With("component", "api-server")
			ctx := cmd.Context()

			coord, pool, err := openCoordinatorWithRetry(ctx, databaseURL, coordinator.Config{}, logger)
			if err != nil {
				return err
			}
			defer pool.Close()

			reg := metrics.NewRegistry(coord)
			handler := apiserver.NewHandler(coord, reg, apiserver.Options{
				AllowedOrigin: corsOrigin,
				Logger:        logger,
			})

			return runtime.ListenAndServeHTTP(ctx, httpAddr, handler, logger)
		},
	}

	cmd.Flags().StringVar(&databaseURL, "database-url", "", "PostgreSQL connection URL (env: DATABASE_URL)")
	cmd.Flags().StringVar(&httpAddr, "http-addr", ":8080", "HTTP listen address (env: HTTP_ADDR)")
	cmd.Flags().StringVar(&corsOrigin, "cors-origin", apiserver.DefaultAllowedOrigin, "Access-Control-Allow-Origin header value (env: CORS_ORIGIN)")
	return cmd
}
