package main

import (
	"fmt"
	"log/slog"

	"github.com/spf13/cobra"

	"github.com/Chends123/mini-acp/internal/coordinator"
)

func newCheckInvariantsCmd() *cobra.Command {
	var databaseURL string

	cmd := &cobra.Command{
		Use:   "check-invariants",
		Short: "Verify cross-table ACID and GPU slot allocation invariants in PostgreSQL",
		RunE: func(cmd *cobra.Command, _ []string) error {
			databaseURL = resolveString(cmd, "database-url", "DATABASE_URL", databaseURL)
			if databaseURL == "" {
				return fmt.Errorf("--database-url or DATABASE_URL is required")
			}

			logger := slog.Default().With("component", "check-invariants")
			ctx := cmd.Context()

			coord, pool, err := openCoordinatorWithRetry(ctx, databaseURL, coordinator.Config{}, logger)
			if err != nil {
				return err
			}
			defer pool.Close()

			if err := coord.AssertInvariants(ctx); err != nil {
				return fmt.Errorf("invariant check failed: %w", err)
			}
			_, _ = fmt.Fprintln(cmd.OutOrStdout(), `{"status":"ok"}`)
			return nil
		},
	}

	cmd.Flags().StringVar(&databaseURL, "database-url", "", "PostgreSQL connection URL (env: DATABASE_URL)")
	return cmd
}
