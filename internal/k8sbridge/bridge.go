package k8sbridge

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	batchlisters "k8s.io/client-go/listers/batch/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/client-go/util/workqueue"

	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/domain"
)

type workKind uint8

const (
	workSyncNode workKind = iota + 1
	workDeleteNode
	workSyncJob
	workReconcileAll
)

type workItem struct {
	kind workKind
	name string
}

type pendingDeleteInfo struct {
	rv           int64
	unknownFinal bool
}

// Bridge synchronizes Mini-ACP's PostgreSQL Coordinator with a Kubernetes cluster.
type Bridge struct {
	client kubernetes.Interface
	coord  *coordinator.Coordinator
	cfg    Config

	isLeader     atomic.Bool
	cachesSynced atomic.Bool
}

// activeState holds per-leadership-session informers, workqueue, and local tracking maps.
// Only one activeState exists per leadership term and is torn down cleanly on lease loss.
type activeState struct {
	bridge      *Bridge
	nodeLister  corelisters.NodeLister
	jobLister   batchlisters.JobNamespaceLister
	podLister   corelisters.PodNamespaceLister
	queue       workqueue.TypedRateLimitingInterface[workItem]
	mu          sync.Mutex
	lastSeenRV  map[string]int64
	pendingDel  map[string]pendingDeleteInfo
	runningJobs map[string]bool
}

// New constructs a validated Bridge between a Kubernetes clientset and PostgreSQL Coordinator.
func New(client kubernetes.Interface, coord *coordinator.Coordinator, cfg Config) (*Bridge, error) {
	if client == nil {
		return nil, fmt.Errorf("%w: kubernetes client must not be nil", domain.ErrInvalidInput)
	}
	if coord == nil {
		return nil, fmt.Errorf("%w: coordinator must not be nil", domain.ErrInvalidInput)
	}
	normCfg, err := normalizeConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &Bridge{
		client: client,
		coord:  coord,
		cfg:    normCfg,
	}, nil
}

// IsLeader reports whether this Bridge instance currently holds active leadership.
func (b *Bridge) IsLeader() bool {
	return b.isLeader.Load()
}

// CheckReadiness verifies PostgreSQL connectivity, Kubernetes API reachability, and—when this
// instance is the active leader—initial Informer cache sync. Standby replicas waiting on the
// Lease pass readiness once PostgreSQL and the Kubernetes API are reachable.
func (b *Bridge) CheckReadiness(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := b.coord.CheckReadiness(ctx); err != nil {
		return fmt.Errorf("coordinator readiness: %w", err)
	}
	_, nsErr := b.client.CoreV1().Namespaces().Get(ctx, b.cfg.WorkloadNamespace, metav1.GetOptions{})
	if b.isLeader.Load() {
		if nsErr != nil {
			return fmt.Errorf("kubernetes workload namespace %s readiness: %w", b.cfg.WorkloadNamespace, nsErr)
		}
		if !b.cachesSynced.Load() {
			return errors.New("k8sbridge leader informer caches not synced")
		}
		return nil
	}
	if nsErr != nil && !apierrors.IsNotFound(nsErr) {
		return fmt.Errorf("kubernetes api readiness: %w", nsErr)
	}
	return nil
}

// Run ensures required Kubernetes namespaces exist and runs the reconciliation loop until ctx
// is canceled. When EnableLeaderElection is true, only the current Lease holder executes
// Informers and cluster mutations.
func (b *Bridge) Run(ctx context.Context) error {
	if err := b.ensureNamespaces(ctx); err != nil {
		return err
	}
	if !b.cfg.EnableLeaderElection {
		return b.runAsLeader(ctx)
	}
	return b.runWithLeaderElection(ctx)
}

func (b *Bridge) ensureNamespaces(ctx context.Context) error {
	if err := b.ensureNamespace(ctx, b.cfg.WorkloadNamespace); err != nil {
		return err
	}
	if b.cfg.EnableLeaderElection && b.cfg.LeaseNamespace != b.cfg.WorkloadNamespace {
		if err := b.ensureNamespace(ctx, b.cfg.LeaseNamespace); err != nil {
			return err
		}
	}
	return nil
}

func (b *Bridge) ensureNamespace(ctx context.Context, name string) error {
	if _, err := b.client.CoreV1().Namespaces().Get(ctx, name, metav1.GetOptions{}); err == nil {
		return nil
	} else if !apierrors.IsNotFound(err) {
		return fmt.Errorf("get namespace %s: %w", name, err)
	}

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: name},
	}
	_, err := b.client.CoreV1().Namespaces().Create(ctx, ns, metav1.CreateOptions{})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("ensure namespace %s: %w", name, err)
	}
	return nil
}

func (b *Bridge) runWithLeaderElection(ctx context.Context) error {
	lock := &resourcelock.LeaseLock{
		LeaseMeta: metav1.ObjectMeta{
			Name:      b.cfg.LeaseName,
			Namespace: b.cfg.LeaseNamespace,
		},
		Client: b.client.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{
			Identity: b.cfg.HolderIdentity,
		},
	}

	for ctx.Err() == nil {
		var (
			activeMu   sync.Mutex
			activeDone chan struct{}
			activeErr  error
			stopped    bool
		)
		electorCtx, cancelElector := context.WithCancel(ctx)

		elector, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
			Lock:            lock,
			LeaseDuration:   b.cfg.LeaseDuration,
			RenewDeadline:   b.cfg.RenewDeadline,
			RetryPeriod:     b.cfg.RetryPeriod,
			ReleaseOnCancel: true,
			Callbacks: leaderelection.LeaderCallbacks{
				OnStartedLeading: func(leadCtx context.Context) {
					activeMu.Lock()
					if stopped || leadCtx.Err() != nil {
						activeMu.Unlock()
						cancelElector()
						return
					}
					done := make(chan struct{})
					activeDone = done
					activeMu.Unlock()
					defer func() {
						close(done)
						// Always cancel electorCtx when the leader loop exits so LeaderElector
						// releases the Lease instead of renewing as an idle zombie leader.
						cancelElector()
					}()

					if runErr := b.runAsLeader(leadCtx); runErr != nil && leadCtx.Err() == nil {
						activeMu.Lock()
						activeErr = runErr
						activeMu.Unlock()
					}
				},
				OnStoppedLeading: func() {
					b.isLeader.Store(false)
					b.cachesSynced.Store(false)
				},
			},
		})
		if err != nil {
			cancelElector()
			return fmt.Errorf("create leader elector: %w", err)
		}

		elector.Run(electorCtx)
		cancelElector()

		activeMu.Lock()
		stopped = true
		done := activeDone
		runErr := activeErr
		activeMu.Unlock()
		if done != nil {
			<-done
		}
		b.isLeader.Store(false)
		b.cachesSynced.Store(false)

		if isContextDone(ctx) {
			break
		}
		if runErr != nil {
			b.observe("leader_loop", time.Now(), runErr)
		}
		if !sleepWithContext(ctx, b.cfg.RetryPeriod) {
			break
		}
	}
	return nil
}

func (b *Bridge) runAsLeader(ctx context.Context) error {
	b.cachesSynced.Store(false)
	b.isLeader.Store(true)
	defer func() {
		b.isLeader.Store(false)
		b.cachesSynced.Store(false)
	}()

	return b.runActive(ctx)
}

func (b *Bridge) runActive(ctx context.Context) error {
	nodeFactory := informers.NewSharedInformerFactoryWithOptions(
		b.client,
		b.cfg.ResyncPeriod,
		informers.WithTweakListOptions(func(opts *metav1.ListOptions) {
			opts.LabelSelector = LabelManagedGPUNode + "=true"
		}),
	)
	jobFactory := informers.NewSharedInformerFactoryWithOptions(
		b.client,
		b.cfg.ResyncPeriod,
		informers.WithNamespace(b.cfg.WorkloadNamespace),
		informers.WithTweakListOptions(func(opts *metav1.ListOptions) {
			opts.LabelSelector = LabelManagedBy + "=" + ManagedByValue
		}),
	)

	nodeInformer := nodeFactory.Core().V1().Nodes()
	jobInformer := jobFactory.Batch().V1().Jobs()
	podInformer := jobFactory.Core().V1().Pods()

	queue := workqueue.NewTypedRateLimitingQueue(
		workqueue.DefaultTypedControllerRateLimiter[workItem](),
	)

	state := &activeState{
		bridge:      b,
		nodeLister:  nodeInformer.Lister(),
		jobLister:   jobInformer.Lister().Jobs(b.cfg.WorkloadNamespace),
		podLister:   podInformer.Lister().Pods(b.cfg.WorkloadNamespace),
		queue:       queue,
		lastSeenRV:  make(map[string]int64),
		pendingDel:  make(map[string]pendingDeleteInfo),
		runningJobs: make(map[string]bool),
	}

	if err := state.registerEventHandlers(nodeInformer.Informer(), jobInformer.Informer(), podInformer.Informer()); err != nil {
		queue.ShutDown()
		return err
	}

	loopCtx, cancelLoop := context.WithCancel(ctx)
	nodeFactory.Start(loopCtx.Done())
	jobFactory.Start(loopCtx.Done())
	defer func() {
		cancelLoop()
		queue.ShutDown()
		nodeFactory.Shutdown()
		jobFactory.Shutdown()
	}()

	if !cache.WaitForCacheSync(
		loopCtx.Done(),
		nodeInformer.Informer().HasSynced,
		jobInformer.Informer().HasSynced,
		podInformer.Informer().HasSynced,
	) {
		if isContextDone(ctx) {
			return nil
		}
		return errors.New("k8sbridge informer caches failed to sync")
	}

	wakeCh, err := b.coord.SubscribeWake(loopCtx, coordinator.WakeK8s)
	if err != nil {
		if isContextDone(ctx) {
			return nil
		}
		return fmt.Errorf("subscribe coordinator k8s wake: %w", err)
	}
	b.cachesSynced.Store(true)

	// Enqueue initial full reconcile after cache sync so any existing DB tasks or admin overrides converge immediately.
	queue.Add(workItem{kind: workReconcileAll})

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		state.runWorker(loopCtx)
	}()
	go func() {
		defer wg.Done()
		state.runWakeFeeder(loopCtx, wakeCh)
	}()

	<-loopCtx.Done()
	queue.ShutDown()
	wg.Wait()
	return nil
}

func (s *activeState) registerEventHandlers(nodeInf, jobInf, podInf cache.SharedIndexInformer) error {
	if _, err := nodeInf.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if node, ok := obj.(*corev1.Node); ok && node != nil {
				s.enqueueNodeSync(node)
			}
		},
		UpdateFunc: func(_, newObj any) {
			if node, ok := newObj.(*corev1.Node); ok && node != nil {
				s.enqueueNodeSync(node)
			}
		},
		DeleteFunc: func(obj any) {
			node, unknown := unwrapDeletedNode(obj)
			if node == nil {
				return
			}
			s.enqueueNodeDelete(node, unknown)
		},
	}); err != nil {
		return fmt.Errorf("register node informer handlers: %w", err)
	}

	if _, err := jobInf.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if job, ok := obj.(*batchv1.Job); ok && job != nil {
				s.queue.Add(workItem{kind: workSyncJob, name: job.Name})
			}
		},
		UpdateFunc: func(_, newObj any) {
			if job, ok := newObj.(*batchv1.Job); ok && job != nil {
				s.queue.Add(workItem{kind: workSyncJob, name: job.Name})
			}
		},
		DeleteFunc: func(obj any) {
			job := unwrapDeletedJob(obj)
			if job != nil {
				s.clearRunningJob(job.Name)
			}
			s.queue.Add(workItem{kind: workReconcileAll})
		},
	}); err != nil {
		return fmt.Errorf("register job informer handlers: %w", err)
	}

	if _, err := podInf.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			s.enqueuePodParentJob(obj)
		},
		UpdateFunc: func(_, newObj any) {
			s.enqueuePodParentJob(newObj)
		},
	}); err != nil {
		return fmt.Errorf("register pod informer handlers: %w", err)
	}
	return nil
}

func (s *activeState) enqueuePodParentJob(obj any) {
	pod, ok := obj.(*corev1.Pod)
	if !ok || pod == nil {
		return
	}
	if jobName := pod.Labels["job-name"]; jobName != "" {
		s.queue.Add(workItem{kind: workSyncJob, name: jobName})
		return
	}
	if jobName := pod.Labels["batch.kubernetes.io/job-name"]; jobName != "" {
		s.queue.Add(workItem{kind: workSyncJob, name: jobName})
	}
}

func (s *activeState) enqueueNodeSync(node *corev1.Node) {
	rv := parseResourceVersion(node.ResourceVersion)
	s.mu.Lock()
	if rv > s.lastSeenRV[node.Name] {
		s.lastSeenRV[node.Name] = rv
	}
	delete(s.pendingDel, node.Name)
	s.mu.Unlock()
	s.queue.Add(workItem{kind: workSyncNode, name: node.Name})
}

func (s *activeState) enqueueNodeDelete(node *corev1.Node, unknown bool) {
	rv := parseResourceVersion(node.ResourceVersion)
	s.mu.Lock()
	prev := s.pendingDel[node.Name]
	if rv > prev.rv {
		prev.rv = rv
	}
	prev.unknownFinal = prev.unknownFinal || unknown
	s.pendingDel[node.Name] = prev
	s.mu.Unlock()
	s.queue.Add(workItem{kind: workDeleteNode, name: node.Name})
}

func (s *activeState) runWakeFeeder(ctx context.Context, wakeCh <-chan struct{}) {
	ticker := time.NewTicker(s.bridge.cfg.ReconcileInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-wakeCh:
			if !ok {
				return
			}
			s.queue.Add(workItem{kind: workReconcileAll})
			ticker.Reset(s.bridge.cfg.ReconcileInterval)
		case <-ticker.C:
			s.queue.Add(workItem{kind: workReconcileAll})
		}
	}
}

func (s *activeState) runWorker(ctx context.Context) {
	for {
		item, shutdown := s.queue.Get()
		if shutdown {
			return
		}
		s.processWorkItem(ctx, item)
	}
}

func (s *activeState) processWorkItem(ctx context.Context, item workItem) {
	defer s.queue.Done(item)

	if ctx.Err() != nil {
		s.queue.Forget(item)
		return
	}
	if err := s.handleWorkItem(ctx, item); err != nil {
		if ctx.Err() == nil {
			s.queue.AddRateLimited(item)
		}
		return
	}
	s.queue.Forget(item)
}

func (b *Bridge) observe(component string, start time.Time, err error) {
	if b.cfg.Observer != nil {
		b.cfg.Observer.OnReconcile(component, time.Since(start), err)
	}
}

func unwrapDeletedNode(obj any) (*corev1.Node, bool) {
	switch v := obj.(type) {
	case *corev1.Node:
		return v, false
	case cache.DeletedFinalStateUnknown:
		if node, ok := v.Obj.(*corev1.Node); ok {
			return node, true
		}
	case *cache.DeletedFinalStateUnknown:
		if v != nil {
			if node, ok := v.Obj.(*corev1.Node); ok {
				return node, true
			}
		}
	}
	return nil, false
}

func unwrapDeletedJob(obj any) *batchv1.Job {
	switch v := obj.(type) {
	case *batchv1.Job:
		return v
	case cache.DeletedFinalStateUnknown:
		if job, ok := v.Obj.(*batchv1.Job); ok {
			return job
		}
	case *cache.DeletedFinalStateUnknown:
		if v != nil {
			if job, ok := v.Obj.(*batchv1.Job); ok {
				return job
			}
		}
	}
	return nil
}

func isContextDone(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return true
	default:
		return false
	}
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
