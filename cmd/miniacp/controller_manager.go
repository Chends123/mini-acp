package main

import (
	"context"
	"fmt"
	"log/slog"
	"path/filepath"
	"time"

	"github.com/spf13/cobra"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/Chends123/mini-acp/internal/apiserver"
	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/k8sbridge"
	"github.com/Chends123/mini-acp/internal/metrics"
	"github.com/Chends123/mini-acp/internal/policy"
	"github.com/Chends123/mini-acp/internal/runtime"
)

// Compile-time check that *metrics.Registry satisfies k8sbridge.Observer without
// internal/metrics importing internal/k8sbridge or k8s.io/*.
var _ k8sbridge.Observer = (*metrics.Registry)(nil)

func newControllerManagerCmd() *cobra.Command {
	var (
		databaseURL          string
		kubeconfig           string
		probeAddr            string
		workloadNamespace    string
		leaseNamespace       string
		leaseName            string
		enableLeaderElection bool
		reconcileInterval    time.Duration
		maxReservedPerTier   int
	)

	cmd := &cobra.Command{
		Use:   "controller-manager",
		Short: "Run the Mini-ACP Kubernetes bridge controller-manager with Lease leader election",
		RunE: func(cmd *cobra.Command, _ []string) error {
			var err error
			databaseURL = resolveString(cmd, "database-url", "DATABASE_URL", databaseURL)
			kubeconfig = resolveString(cmd, "kubeconfig", "KUBECONFIG", kubeconfig)
			probeAddr = resolveString(cmd, "probe-addr", "PROBE_ADDR", probeAddr)
			workloadNamespace = resolveString(cmd, "workload-namespace", "WORKLOAD_NAMESPACE", workloadNamespace)
			leaseNamespace = resolveString(cmd, "lease-namespace", "LEASE_NAMESPACE", leaseNamespace)
			leaseName = resolveString(cmd, "lease-name", "LEASE_NAME", leaseName)
			if enableLeaderElection, err = resolveBool(cmd, "enable-leader-election", "ENABLE_LEADER_ELECTION", enableLeaderElection); err != nil {
				return err
			}
			if reconcileInterval, err = resolveDuration(cmd, "reconcile-interval", "RECONCILE_INTERVAL", reconcileInterval); err != nil {
				return err
			}
			if maxReservedPerTier, err = resolveInt(cmd, "max-reserved-per-tier", "MAX_RESERVED_PER_TIER", maxReservedPerTier); err != nil {
				return err
			}

			if databaseURL == "" {
				return fmt.Errorf("--database-url or DATABASE_URL is required")
			}
			if reconcileInterval <= 0 {
				return fmt.Errorf("--reconcile-interval must be > 0")
			}
			if maxReservedPerTier <= 0 {
				return fmt.Errorf("--max-reserved-per-tier must be > 0")
			}

			restCfg, err := buildKubeConfig(kubeconfig)
			if err != nil {
				return err
			}
			clientset, err := kubernetes.NewForConfig(restCfg)
			if err != nil {
				return fmt.Errorf("create kubernetes client: %w", err)
			}

			logger := slog.Default().With("component", "controller-manager")
			ctx := cmd.Context()

			coord, pool, err := runtime.OpenCoordinator(ctx, databaseURL, coordinator.Config{
				Policy: policy.Config{
					MaxReservedPerTier: maxReservedPerTier,
				},
			})
			if err != nil {
				return err
			}
			defer pool.Close()

			reg := metrics.NewRegistry(coord)
			bridge, err := k8sbridge.New(clientset, coord, k8sbridge.Config{
				WorkloadNamespace:    workloadNamespace,
				LeaseNamespace:       leaseNamespace,
				LeaseName:            leaseName,
				EnableLeaderElection: enableLeaderElection,
				ReconcileInterval:    reconcileInterval,
				Observer:             reg,
			})
			if err != nil {
				return err
			}

			probeHandler := apiserver.NewProbeHandler(bridge.CheckReadiness, reg)

			return runWithProbeServer(ctx, probeAddr, probeHandler, logger, func(runCtx context.Context) error {
				return bridge.Run(runCtx)
			})
		},
	}

	cmd.Flags().StringVar(&databaseURL, "database-url", "", "PostgreSQL connection URL (env: DATABASE_URL)")
	cmd.Flags().StringVar(&kubeconfig, "kubeconfig", "", "Path to kubeconfig; falls back to in-cluster config when empty (env: KUBECONFIG)")
	cmd.Flags().StringVar(&probeAddr, "probe-addr", ":8082", "Probe and metrics HTTP listen address (env: PROBE_ADDR)")
	cmd.Flags().StringVar(&workloadNamespace, "workload-namespace", k8sbridge.DefaultWorkloadNamespace, "Kubernetes namespace for workload Jobs (env: WORKLOAD_NAMESPACE)")
	cmd.Flags().StringVar(&leaseNamespace, "lease-namespace", k8sbridge.DefaultLeaseNamespace, "Kubernetes namespace for leader-election Lease (env: LEASE_NAMESPACE)")
	cmd.Flags().StringVar(&leaseName, "lease-name", k8sbridge.DefaultLeaseName, "Leader-election Lease name (env: LEASE_NAME)")
	cmd.Flags().BoolVar(&enableLeaderElection, "enable-leader-election", true, "Enable Kubernetes Lease leader election (env: ENABLE_LEADER_ELECTION)")
	cmd.Flags().DurationVar(&reconcileInterval, "reconcile-interval", k8sbridge.DefaultReconcileInterval, "Periodic Kubernetes reconciliation interval (env: RECONCILE_INTERVAL)")
	cmd.Flags().IntVar(&maxReservedPerTier, "max-reserved-per-tier", policy.DefaultMaxReservedPerTier, "Maximum simultaneous drain reservations per (flavor, total_gpus) tier (env: MAX_RESERVED_PER_TIER)")
	return cmd
}

func buildKubeConfig(kubeconfigPath string) (*rest.Config, error) {
	if kubeconfigPath != "" {
		paths := filepath.SplitList(kubeconfigPath)
		rules := &clientcmd.ClientConfigLoadingRules{}
		if len(paths) == 1 {
			rules.ExplicitPath = paths[0]
		} else {
			rules.Precedence = paths
		}
		cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
			rules,
			&clientcmd.ConfigOverrides{},
		).ClientConfig()
		if err != nil {
			return nil, fmt.Errorf("load kubeconfig %q: %w", kubeconfigPath, err)
		}
		return cfg, nil
	}
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf("load in-cluster kubernetes config (set --kubeconfig or KUBECONFIG outside cluster): %w", err)
	}
	return cfg, nil
}
