package k8sbridge

import (
	"context"
	"errors"
	"fmt"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/domain"
)

var errLeadershipLost = errors.New("k8sbridge leadership lost before mutation")

func (s *activeState) verifyActiveLeadership(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !s.bridge.isLeader.Load() {
		return errLeadershipLost
	}
	if !s.bridge.cfg.EnableLeaderElection {
		return nil
	}
	// Verify Lease ownership directly against CoordinationV1 on cluster writes when Lease is contested/expiring,
	// or rely on fast Lease check? Wait: checking Lease on rare Job Create / Node Update (NOT reads) is 1 GET
	// that closes even delayed Release HTTP races completely!
	lease, err := s.bridge.client.CoordinationV1().Leases(s.bridge.cfg.LeaseNamespace).Get(ctx, s.bridge.cfg.LeaseName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("verify active lease: %w", err)
	}
	if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != s.bridge.cfg.HolderIdentity {
		return errLeadershipLost
	}
	return nil
}

func (s *activeState) handleWorkItem(ctx context.Context, item workItem) error {
	switch item.kind {
	case workSyncNode:
		return s.handleSyncNode(ctx, item.name)
	case workDeleteNode:
		return s.handleDeleteNode(ctx, item.name)
	case workSyncJob:
		return s.handleSyncJob(ctx, item.name)
	case workReconcileAll:
		return s.reconcileAll(ctx)
	default:
		return nil
	}
}

func (s *activeState) handleSyncNode(ctx context.Context, nodeName string) error {
	start := time.Now()
	node, err := s.nodeLister.Get(nodeName)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		s.bridge.observe("node_sync", start, err)
		return err
	}
	if node.Labels[LabelManagedGPUNode] != "true" {
		err = s.syncDeletedOrUnmanagedNode(ctx, nodeName, parseResourceVersion(node.ResourceVersion))
		s.bridge.observe("node_sync", start, err)
		return err
	}

	obs, err := nodeToObservation(node)
	if err != nil {
		s.bridge.observe("node_sync", start, err)
		return err
	}

	if err := s.bridge.coord.SyncNodeFromK8s(ctx, obs); err != nil {
		s.bridge.observe("node_sync", start, err)
		return err
	}

	if hasLingeringRecoveryTaint(node) {
		s.queue.Add(workItem{kind: workReconcileAll})
	}
	s.bridge.observe("node_sync", start, nil)
	return nil
}

func (s *activeState) handleDeleteNode(ctx context.Context, nodeName string) error {
	start := time.Now()
	err := s.syncDeletedOrUnmanagedNode(ctx, nodeName, 0)
	s.bridge.observe("node_delete", start, err)
	return err
}

func (s *activeState) syncDeletedOrUnmanagedNode(ctx context.Context, nodeName string, minLastRV int64) error {
	// Confirm against the API server before marking DOWN in case the node was recreated rapidly,
	// AND verify that the live node still carries miniacp.io/managed-gpu-node=true.
	var liveUnmanagedRV int64
	liveNode, err := s.bridge.client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err == nil {
		if liveNode.Labels[LabelManagedGPUNode] == "true" {
			obs, convErr := nodeToObservation(liveNode)
			if convErr != nil {
				return convErr
			}
			return s.bridge.coord.SyncNodeFromK8s(ctx, obs)
		}
		liveUnmanagedRV = parseResourceVersion(liveNode.ResourceVersion)
	} else if !apierrors.IsNotFound(err) {
		return err
	}

	nodeID, err := domain.ParseNodeID(nodeName)
	if err != nil {
		return err
	}

	rv := max(s.computeDeleteRV(nodeName, minLastRV), liveUnmanagedRV)
	if minLastRV > 0 && rv <= minLastRV {
		rv = minLastRV + 1
	}
	obs := coordinator.NodeObservation{
		NodeID:          nodeID,
		Flavor:          "",
		GPUModel:        DefaultGPUModel,
		TotalGPUs:       0,
		K8sState:        domain.NodeDown,
		ResourceVersion: rv,
	}
	if err := s.bridge.coord.SyncNodeFromK8s(ctx, obs); err != nil {
		return err
	}
	s.recordDeleteRV(nodeName, rv)
	return nil
}

func (s *activeState) computeDeleteRV(nodeName string, minLastRV int64) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()

	info := s.pendingDel[nodeName]
	last := max(s.lastSeenRV[nodeName], minLastRV)
	if !info.unknownFinal && info.rv > last {
		return info.rv
	}
	base := max(info.rv, last)
	if base == 0 {
		return 0
	}
	return base + 1
}

func (s *activeState) recordDeleteRV(nodeName string, rv int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rv > s.lastSeenRV[nodeName] {
		s.lastSeenRV[nodeName] = rv
	}
	delete(s.pendingDel, nodeName)
}

func (s *activeState) handleSyncJob(ctx context.Context, jobName string) error {
	start := time.Now()
	job, err := s.jobLister.Get(jobName)
	if apierrors.IsNotFound(err) {
		s.clearRunningJob(jobName)
		return nil
	}
	if err != nil {
		s.bridge.observe("job_sync", start, err)
		return err
	}

	err = s.convergeJobStatus(ctx, job, "")
	s.bridge.observe("job_sync", start, err)
	return err
}

func (s *activeState) convergeJobStatus(ctx context.Context, job *batchv1.Job, knownDBPhase string) error {
	taskID, attemptNo, ok := extractJobAttempt(job)
	if !ok {
		return nil
	}

	outcome, reason := classifyJobStatus(job)
	switch outcome {
	case jobOutcomeComplete:
		s.clearRunningJob(job.Name)
		_, err := s.bridge.coord.CompleteTask(ctx, taskID, &attemptNo)
		if errors.Is(err, domain.ErrNotFound) {
			return nil
		}
		return err
	case jobOutcomeFailed:
		s.clearRunningJob(job.Name)
		return s.bridge.coord.FailOrRetryAttempt(ctx, taskID, attemptNo, reason)
	case jobOutcomeActive:
		if !s.hasRunningPodForJob(job.Name) {
			return nil
		}
		if knownDBPhase == "Running" || (knownDBPhase == "" && s.isRunningJobReported(job.Name)) {
			return nil
		}
		if err := s.bridge.coord.UpdateAttemptK8sPhase(ctx, taskID, attemptNo, "Running"); err != nil {
			return err
		}
		s.markRunningJobReported(job.Name)
		return nil
	default:
		return nil
	}
}

func (s *activeState) hasRunningPodForJob(jobName string) bool {
	if s.podLister == nil {
		return true
	}
	pods, err := s.podLister.List(labels.Everything())
	if err != nil {
		return false
	}
	for _, pod := range pods {
		if pod.Status.Phase != corev1.PodRunning {
			continue
		}
		if pod.Labels["job-name"] == jobName || pod.Labels["batch.kubernetes.io/job-name"] == jobName {
			return true
		}
	}
	return false
}

func (s *activeState) reconcileAll(ctx context.Context) error {
	nodeErr := s.reconcileNodeAdminStates(ctx)
	jobErr := s.reconcileJobs(ctx)
	return errors.Join(nodeErr, jobErr)
}

func (s *activeState) reconcileNodeAdminStates(ctx context.Context) error {
	start := time.Now()
	dbNodes, err := s.bridge.coord.ListNodes(ctx)
	if err != nil {
		s.bridge.observe("reconcile_nodes", start, err)
		return fmt.Errorf("list coordinator nodes: %w", err)
	}

	var errs []error
	for _, dbNode := range dbNodes {
		k8sNode, err := s.nodeLister.Get(dbNode.NodeID.String())
		if apierrors.IsNotFound(err) {
			if dbNode.K8sState != domain.NodeDown || dbNode.TotalGPUs > 0 {
				if delErr := s.syncDeletedOrUnmanagedNode(ctx, dbNode.NodeID.String(), dbNode.LastK8sRV); delErr != nil {
					errs = append(errs, fmt.Errorf("reconcile missing node %s: %w", dbNode.NodeID, delErr))
				}
			}
			continue
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("get cached node %s: %w", dbNode.NodeID, err))
			continue
		}
		if k8sNode.Labels[LabelManagedGPUNode] != "true" {
			if dbNode.K8sState != domain.NodeDown || dbNode.TotalGPUs > 0 {
				if delErr := s.syncDeletedOrUnmanagedNode(ctx, dbNode.NodeID.String(), dbNode.LastK8sRV); delErr != nil {
					errs = append(errs, fmt.Errorf("reconcile unmanaged node %s: %w", dbNode.NodeID, delErr))
				}
			}
			continue
		}

		mutated, changed := desiredNodeMutation(k8sNode, dbNode)
		if !changed {
			continue
		}
		if err := s.verifyActiveLeadership(ctx); err != nil {
			errs = append(errs, err)
			break
		}

		if _, err := s.bridge.client.CoreV1().Nodes().Update(ctx, mutated, metav1.UpdateOptions{}); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			errs = append(errs, fmt.Errorf("update node %s: %w", dbNode.NodeID, err))
		}
	}

	joined := errors.Join(errs...)
	s.bridge.observe("reconcile_nodes", start, joined)
	return joined
}

func (s *activeState) reconcileJobs(ctx context.Context) error {
	start := time.Now()
	runningAttempts, err := s.bridge.coord.ListRunningAttempts(ctx)
	if err != nil {
		s.bridge.observe("reconcile_jobs", start, err)
		return fmt.Errorf("list running attempts: %w", err)
	}

	runningByJobName := make(map[string]coordinator.RunningAttemptRecord, len(runningAttempts))
	for _, att := range runningAttempts {
		runningByJobName[att.JobName] = att
	}

	existingJobs, err := s.jobLister.List(labels.Everything())
	if err != nil {
		s.bridge.observe("reconcile_jobs", start, err)
		return fmt.Errorf("list cached jobs: %w", err)
	}

	existingByName := make(map[string]*batchv1.Job, len(existingJobs))
	var errs []error

	for _, job := range existingJobs {
		existingByName[job.Name] = job
		if job.DeletionTimestamp != nil {
			continue
		}

		if att, stillRunning := runningByJobName[job.Name]; stillRunning {
			if err := s.convergeJobStatus(ctx, job, att.K8sPhase); err != nil {
				errs = append(errs, fmt.Errorf("converge job %s status: %w", job.Name, err))
			}
			continue
		}

		// Attempt is no longer RUNNING in PostgreSQL (COMPLETED, CANCELED, or EVICTED).
		// Leave naturally Completed Jobs for ttlSecondsAfterFinished; delete all others immediately.
		if isJobComplete(job) {
			s.clearRunningJob(job.Name)
			continue
		}
		if err := s.deleteJobBackground(ctx, job.Name); err != nil {
			errs = append(errs, fmt.Errorf("delete orphan job %s: %w", job.Name, err))
		}
	}

	for _, att := range runningAttempts {
		if _, exists := existingByName[att.JobName]; exists {
			continue
		}
		if err := s.createJobWithFence(ctx, att); err != nil {
			errs = append(errs, fmt.Errorf("create job %s: %w", att.JobName, err))
		}
	}

	joined := errors.Join(errs...)
	s.bridge.observe("reconcile_jobs", start, joined)
	return joined
}

func (s *activeState) deleteJobBackground(ctx context.Context, jobName string) error {
	if err := s.verifyActiveLeadership(ctx); err != nil {
		return err
	}
	policy := metav1.DeletePropagationBackground
	err := s.bridge.client.BatchV1().Jobs(s.bridge.cfg.WorkloadNamespace).Delete(ctx, jobName, metav1.DeleteOptions{
		PropagationPolicy: &policy,
	})
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	s.clearRunningJob(jobName)
	return nil
}

// createJobWithFence performs a pre-create stale-read check against PostgreSQL and the K8s
// Node cache before creating a batch/v1 Job, preventing zombie Jobs after concurrent cancel,
// early completion, or node DOWN transitions.
func (s *activeState) createJobWithFence(ctx context.Context, att coordinator.RunningAttemptRecord) error {
	detail, err := s.bridge.coord.GetTask(ctx, att.TaskID)
	if errors.Is(err, domain.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if detail.Status != domain.TaskRunning ||
		detail.CurrentAttempt != int(att.AttemptNo) ||
		detail.AssignedNodeID == nil ||
		*detail.AssignedNodeID != att.NodeID {
		return nil
	}

	k8sNode, err := s.nodeLister.Get(att.NodeID.String())
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if k8sNode.Annotations[AnnotationNodeState] == NodeStateDownAnnotationValue || !isNodeReady(k8sNode) {
		return nil
	}

	job, err := buildJobSpec(att, s.bridge.cfg.WorkloadNamespace, s.bridge.cfg.JobTTLSecondsAfterFinished)
	if err != nil {
		return err
	}

	if err := s.verifyActiveLeadership(ctx); err != nil {
		return err
	}

	_, err = s.bridge.client.BatchV1().Jobs(s.bridge.cfg.WorkloadNamespace).Create(ctx, job, metav1.CreateOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			if nsErr := s.bridge.ensureNamespace(ctx, s.bridge.cfg.WorkloadNamespace); nsErr != nil {
				return nsErr
			}
			_, err = s.bridge.client.BatchV1().Jobs(s.bridge.cfg.WorkloadNamespace).Create(ctx, job, metav1.CreateOptions{})
		}
		if apierrors.IsAlreadyExists(err) {
			return s.repairOrConvergeExistingJob(ctx, att)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *activeState) repairOrConvergeExistingJob(ctx context.Context, att coordinator.RunningAttemptRecord) error {
	liveJob, err := s.bridge.client.BatchV1().Jobs(s.bridge.cfg.WorkloadNamespace).Get(ctx, att.JobName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if liveJob.Labels == nil || liveJob.Labels[LabelManagedBy] != ManagedByValue ||
		liveJob.Labels[LabelTaskID] != att.TaskID.String() {
		repaired := liveJob.DeepCopy()
		if repaired.Labels == nil {
			repaired.Labels = make(map[string]string)
		}
		repaired.Labels[LabelManagedBy] = ManagedByValue
		repaired.Labels[LabelTaskID] = att.TaskID.String()
		repaired.Labels[LabelAttemptNo] = fmt.Sprintf("%d", att.AttemptNo)
		if updated, uErr := s.bridge.client.BatchV1().Jobs(s.bridge.cfg.WorkloadNamespace).Update(ctx, repaired, metav1.UpdateOptions{}); uErr == nil {
			liveJob = updated
		}
	}
	return s.convergeJobStatus(ctx, liveJob, att.K8sPhase)
}

func (s *activeState) isRunningJobReported(jobName string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.runningJobs[jobName]
}

func (s *activeState) markRunningJobReported(jobName string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.runningJobs[jobName] = true
}

func (s *activeState) clearRunningJob(jobName string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.runningJobs, jobName)
}
