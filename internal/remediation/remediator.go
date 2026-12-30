/*
Copyright 2026 The OpsFlow Authors.
Licensed under the Apache License, Version 2.0.
*/

package remediation

import (
	"context"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	resiliencev1alpha1 "github.com/opsflow/opsflow-ha-operator/api/v1alpha1"
	"github.com/opsflow/opsflow-ha-operator/internal/metrics"
)

const RestartedAtAnnotation = "resilience.opsflow.io/restartedAt"

// Outcome captures the decision and side effects of a remediation evaluation.
type Outcome struct {
	Executed            bool
	InCooldown          bool
	CircuitOpen         bool
	DeferredForStartup  bool
	SkippedActivePod    bool
	SkippedOnDeleteSTS  bool
	Action              resiliencev1alpha1.RemediationActionType
	Message             string
	EvidenceRef         string
	EvidenceSummary     string
	UpdatedHistory      []metav1.Time
	CountLastHour       int32
	NextEscalationIndex int32
}

// Remediator executes blast-radius-guarded self-healing actions against Kubernetes workloads.
type Remediator struct {
	client     client.Client
	logFetcher PodLogFetcher
	nowFunc    func() time.Time
}

// New creates a Remediator.
func New(c client.Client) *Remediator {
	return &Remediator{
		client:  c,
		nowFunc: time.Now,
	}
}

// WithLogFetcher attaches a PodLogFetcher for pre-deletion forensic log capture.
func (r *Remediator) WithLogFetcher(f PodLogFetcher) *Remediator {
	r.logFetcher = f
	return r
}

// WithClock overrides time source for deterministic testing.
func (r *Remediator) WithClock(fn func() time.Time) *Remediator {
	r.nowFunc = fn
	return r
}

// PruneHistory filters remediation timestamps to the sliding 1-hour window.
func PruneHistory(history []metav1.Time, now time.Time) []metav1.Time {
	cutoff := now.Add(-1 * time.Hour)
	var kept []metav1.Time
	for _, ts := range history {
		if !ts.Time.Before(cutoff) {
			kept = append(kept, ts)
		}
	}
	return kept
}

// Remediate evaluates guards (rate limit, cooldown, startup probe, active pod protection)
// and executes the next configured remediation step if permitted.
func (r *Remediator) Remediate(
	ctx context.Context,
	policy *resiliencev1alpha1.WorkloadHealthPolicy,
	unhealthyPods []corev1.Pod,
	activePodName string,
) (Outcome, error) {
	now := r.nowFunc().UTC()
	recent := PruneHistory(policy.Status.RemediationHistory, now)
	out := Outcome{
		UpdatedHistory:      recent,
		CountLastHour:       int32(len(recent)),
		NextEscalationIndex: policy.Status.EscalationStep,
	}

	spec := policy.Spec.Remediation
	if spec == nil || !spec.Enabled {
		out.Message = "remediation is disabled"
		return out, nil
	}

	cooldownSec := spec.CooldownSeconds
	if cooldownSec == 0 {
		cooldownSec = 180
	}
	if policy.Status.LastRemediationTime != nil && cooldownSec > 0 {
		elapsed := now.Sub(policy.Status.LastRemediationTime.Time)
		if elapsed < time.Duration(cooldownSec)*time.Second {
			out.InCooldown = true
			remaining := time.Duration(cooldownSec)*time.Second - elapsed
			out.Message = fmt.Sprintf("remediation cooldown active (%ds remaining)", int(remaining.Seconds()))
			return out, nil
		}
	}

	maxPerHour := spec.MaxAttemptsPerHour
	if maxPerHour <= 0 {
		maxPerHour = 3
	}
	if int32(len(recent)) >= maxPerHour {
		out.CircuitOpen = true
		out.Message = fmt.Sprintf("circuit breaker open: reached %d/%d remediation attempts in the last hour", len(recent), maxPerHour)
		metrics.RemediationTotal.WithLabelValues(policy.Namespace, policy.Name, "circuit_breaker", "open").Inc()
		return out, nil
	}

	respectStartup := true
	if spec.RespectStartupProbe != nil {
		respectStartup = *spec.RespectStartupProbe
	}
	protectActive := true
	if spec.ProtectActivePod != nil {
		protectActive = *spec.ProtectActivePod
	}

	// Filter unhealthy pods through startup/terminating and active-pod protection guards.
	var eligiblePods []corev1.Pod
	deferredStartup := false
	skippedActive := false
	undeterminedActive := false
	for _, pod := range unhealthyPods {
		if pod.DeletionTimestamp != nil {
			deferredStartup = true
			continue
		}
		if respectStartup && isPodStarting(&pod) {
			deferredStartup = true
			continue
		}
		if policy.Spec.Mode == resiliencev1alpha1.PolicyModeActiveStandby && protectActive {
			if activePodName != "" && pod.Name == activePodName {
				skippedActive = true
				continue
			}
			// Fail-safe: if Active detection failed/timed out (activePodName == ""), never blindly delete
			// a pod whose containers are actively running, as it may be serving live traffic.
			if activePodName == "" && isPodContainersAlive(&pod) {
				skippedActive = true
				undeterminedActive = true
				continue
			}
		}
		eligiblePods = append(eligiblePods, pod)
	}

	actions := spec.Actions
	if len(actions) == 0 {
		actions = []resiliencev1alpha1.RemediationActionType{resiliencev1alpha1.RemediationDeleteUnhealthyPod}
	}

	stepIdx := int(policy.Status.EscalationStep)
	if stepIdx < 0 || stepIdx >= len(actions) {
		stepIdx = 0
	}
	chosen := actions[stepIdx]

	// If RolloutRestart is requested on a StatefulSet with OnDelete updateStrategy, guard against no-op restart.
	if chosen == resiliencev1alpha1.RemediationRolloutRestart {
		isOnDelete, err := r.isTargetOnDeleteStatefulSet(ctx, policy)
		if err != nil {
			return out, err
		}
		if isOnDelete {
			out.SkippedOnDeleteSTS = true
			// Fall back to DeleteUnhealthyPod if available in actions, otherwise skip safely with explanation.
			fallbackFound := false
			for _, act := range actions {
				if act == resiliencev1alpha1.RemediationDeleteUnhealthyPod {
					chosen = resiliencev1alpha1.RemediationDeleteUnhealthyPod
					fallbackFound = true
					break
				}
			}
			if !fallbackFound {
				out.Message = "skipped RolloutRestart: target StatefulSet uses OnDelete updateStrategy"
				metrics.RemediationTotal.WithLabelValues(policy.Namespace, policy.Name, string(resiliencev1alpha1.RemediationRolloutRestart), "skipped_ondelete").Inc()
				return out, nil
			}
		}
	}

	switch chosen {
	case resiliencev1alpha1.RemediationDeleteUnhealthyPod:
		if len(eligiblePods) == 0 {
			out.DeferredForStartup = deferredStartup
			out.SkippedActivePod = skippedActive
			switch {
			case skippedActive && undeterminedActive:
				out.Message = "active pod undetermined; protecting running pod(s) from automatic deletion (protectActivePod=true)"
			case skippedActive:
				out.Message = fmt.Sprintf("active pod %s protected from automatic deletion (protectActivePod=true)", activePodName)
			case deferredStartup:
				out.Message = "remediation deferred: pod is initializing (startupProbe) or terminating"
			default:
				out.Message = "no eligible unhealthy pods found to delete"
			}
			return out, nil
		}
		targetPod := eligiblePods[0]
		// Capture forensic evidence (logs, termination state, K8s events) BEFORE deleting the pod.
		if ev := r.capturePreDeletionEvidence(ctx, policy, &targetPod, now); ev != nil {
			out.EvidenceRef = ev.ConfigMapRef
			out.EvidenceSummary = ev.Summary
		}
		if err := r.client.Delete(ctx, &targetPod); err != nil {
			metrics.RemediationTotal.WithLabelValues(policy.Namespace, policy.Name, string(chosen), "error").Inc()
			return out, fmt.Errorf("delete unhealthy pod %s/%s: %w", targetPod.Namespace, targetPod.Name, err)
		}
		out.Message = fmt.Sprintf("deleted unhealthy pod %s/%s", targetPod.Namespace, targetPod.Name)
		if out.EvidenceRef != "" {
			out.Message += fmt.Sprintf(" (evidence=%s)", out.EvidenceRef)
		}
		if out.SkippedOnDeleteSTS {
			out.Message += " (fallback from RolloutRestart on OnDelete StatefulSet)"
		}

	case resiliencev1alpha1.RemediationRolloutRestart:
		if deferredStartup && len(eligiblePods) == 0 && len(unhealthyPods) > 0 {
			out.DeferredForStartup = true
			out.Message = "rollout restart deferred: pods are still initializing or terminating"
			return out, nil
		}
		msg, err := r.executeRolloutRestart(ctx, policy, now)
		if err != nil {
			metrics.RemediationTotal.WithLabelValues(policy.Namespace, policy.Name, string(chosen), "error").Inc()
			return out, err
		}
		out.Message = msg

	case resiliencev1alpha1.RemediationRunJob:
		msg, err := r.executeRemediationJob(ctx, policy, now)
		if err != nil {
			metrics.RemediationTotal.WithLabelValues(policy.Namespace, policy.Name, string(chosen), "error").Inc()
			return out, err
		}
		out.Message = msg

	default:
		return out, fmt.Errorf("unsupported remediation action: %s", chosen)
	}

	nowMeta := metav1.NewTime(now)
	out.Executed = true
	out.Action = chosen
	out.UpdatedHistory = append(recent, nowMeta)
	out.CountLastHour = int32(len(out.UpdatedHistory))
	out.NextEscalationIndex = int32((stepIdx + 1) % len(actions))
	metrics.RemediationTotal.WithLabelValues(policy.Namespace, policy.Name, string(chosen), "success").Inc()
	return out, nil
}

func isPodStarting(pod *corev1.Pod) bool {
	if pod.Status.Phase == corev1.PodPending {
		return true
	}
	for _, cs := range pod.Status.ContainerStatuses {
		// When a container has a startupProbe in Kubernetes, cs.Started remains false until startupProbe succeeds
		// while RestartCount is still 0 during initial boot.
		if cs.Started != nil && !*cs.Started && cs.RestartCount == 0 && cs.State.Running != nil {
			return true
		}
	}
	return false
}

func isPodContainersAlive(pod *corev1.Pod) bool {
	if pod.Status.Phase != corev1.PodRunning {
		return false
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Terminated != nil {
			return false
		}
		if cs.State.Waiting != nil && (cs.State.Waiting.Reason == "CrashLoopBackOff" ||
			cs.State.Waiting.Reason == "ErrImagePull" ||
			cs.State.Waiting.Reason == "ImagePullBackOff") {
			return false
		}
		if cs.State.Running == nil {
			return false
		}
	}
	return true
}

func (r *Remediator) targetNamespace(policy *resiliencev1alpha1.WorkloadHealthPolicy) string {
	if policy.Spec.TargetRef != nil && policy.Spec.TargetRef.Namespace != "" {
		return policy.Spec.TargetRef.Namespace
	}
	return policy.Namespace
}

func (r *Remediator) isTargetOnDeleteStatefulSet(ctx context.Context, policy *resiliencev1alpha1.WorkloadHealthPolicy) (bool, error) {
	if policy.Spec.TargetRef == nil || policy.Spec.TargetRef.Kind != "StatefulSet" {
		return false, nil
	}
	stsList, err := r.resolveStatefulSets(ctx, policy)
	if err != nil {
		return false, err
	}
	for _, sts := range stsList {
		if sts.Spec.UpdateStrategy.Type == appsv1.OnDeleteStatefulSetStrategyType {
			return true, nil
		}
	}
	return false, nil
}

func (r *Remediator) resolveStatefulSets(ctx context.Context, policy *resiliencev1alpha1.WorkloadHealthPolicy) ([]appsv1.StatefulSet, error) {
	ns := r.targetNamespace(policy)
	ref := policy.Spec.TargetRef
	if ref.Name != "" {
		var sts appsv1.StatefulSet
		if err := r.client.Get(ctx, types.NamespacedName{Namespace: ns, Name: ref.Name}, &sts); err != nil {
			return nil, err
		}
		return []appsv1.StatefulSet{sts}, nil
	}
	var list appsv1.StatefulSetList
	opts := []client.ListOption{client.InNamespace(ns)}
	if ref.LabelSelector != nil {
		sel, err := metav1.LabelSelectorAsSelector(ref.LabelSelector)
		if err != nil {
			return nil, err
		}
		opts = append(opts, client.MatchingLabelsSelector{Selector: sel})
	}
	if err := r.client.List(ctx, &list, opts...); err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (r *Remediator) executeRolloutRestart(ctx context.Context, policy *resiliencev1alpha1.WorkloadHealthPolicy, now time.Time) (string, error) {
	if policy.Spec.TargetRef == nil {
		return "", fmt.Errorf("targetRef is required for RolloutRestart")
	}
	ns := r.targetNamespace(policy)
	ref := policy.Spec.TargetRef
	ts := now.Format(time.RFC3339)

	switch ref.Kind {
	case "Deployment":
		var targets []appsv1.Deployment
		if ref.Name != "" {
			var d appsv1.Deployment
			if err := r.client.Get(ctx, types.NamespacedName{Namespace: ns, Name: ref.Name}, &d); err != nil {
				return "", err
			}
			targets = append(targets, d)
		} else {
			var list appsv1.DeploymentList
			sel := labels.Everything()
			if ref.LabelSelector != nil {
				var err error
				sel, err = metav1.LabelSelectorAsSelector(ref.LabelSelector)
				if err != nil {
					return "", err
				}
			}
			if err := r.client.List(ctx, &list, client.InNamespace(ns), client.MatchingLabelsSelector{Selector: sel}); err != nil {
				return "", err
			}
			targets = list.Items
		}
		if len(targets) == 0 {
			return "", fmt.Errorf("no Deployment matched in namespace %s", ns)
		}
		for i := range targets {
			d := &targets[i]
			if d.Spec.Template.Annotations == nil {
				d.Spec.Template.Annotations = map[string]string{}
			}
			d.Spec.Template.Annotations[RestartedAtAnnotation] = ts
			if err := r.client.Update(ctx, d); err != nil {
				return "", err
			}
		}
		return fmt.Sprintf("triggered rollout restart on %d Deployment(s) in %s", len(targets), ns), nil

	case "StatefulSet":
		targets, err := r.resolveStatefulSets(ctx, policy)
		if err != nil {
			return "", err
		}
		if len(targets) == 0 {
			return "", fmt.Errorf("no StatefulSet matched in namespace %s", ns)
		}
		for i := range targets {
			s := &targets[i]
			if s.Spec.Template.Annotations == nil {
				s.Spec.Template.Annotations = map[string]string{}
			}
			s.Spec.Template.Annotations[RestartedAtAnnotation] = ts
			if err := r.client.Update(ctx, s); err != nil {
				return "", err
			}
		}
		return fmt.Sprintf("triggered rollout restart on %d StatefulSet(s) in %s", len(targets), ns), nil

	case "DaemonSet":
		var ds appsv1.DaemonSet
		if err := r.client.Get(ctx, types.NamespacedName{Namespace: ns, Name: ref.Name}, &ds); err != nil {
			return "", err
		}
		if ds.Spec.Template.Annotations == nil {
			ds.Spec.Template.Annotations = map[string]string{}
		}
		ds.Spec.Template.Annotations[RestartedAtAnnotation] = ts
		if err := r.client.Update(ctx, &ds); err != nil {
			return "", err
		}
		return fmt.Sprintf("triggered rollout restart on DaemonSet %s/%s", ns, ds.Name), nil

	default:
		return "", fmt.Errorf("RolloutRestart unsupported for targetRef.kind=%s", ref.Kind)
	}
}

func (r *Remediator) executeRemediationJob(ctx context.Context, policy *resiliencev1alpha1.WorkloadHealthPolicy, now time.Time) (string, error) {
	if policy.Spec.Remediation == nil || policy.Spec.Remediation.RemediationJob == nil {
		return "", fmt.Errorf("remediationJob spec is required for RunRemediationJob")
	}
	jobCfg := policy.Spec.Remediation.RemediationJob
	pullPolicy := jobCfg.ImagePullPolicy
	if pullPolicy == "" {
		pullPolicy = corev1.PullIfNotPresent
	}
	ttl := int32(300)
	if jobCfg.TTLSecondsAfterFinished != nil {
		ttl = *jobCfg.TTLSecondsAfterFinished
	}
	backoff := int32(1)
	jobName := fmt.Sprintf("remediate-%s-%d", policy.Name, now.Unix())
	if len(jobName) > 63 {
		jobName = jobName[:63]
	}

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName,
			Namespace: policy.Namespace,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by": "opsflow-ha-operator",
				"resilience.opsflow.io/policy": policy.Name,
			},
		},
		Spec: batchv1.JobSpec{
			TTLSecondsAfterFinished: &ttl,
			BackoffLimit:            &backoff,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					ServiceAccountName: jobCfg.ServiceAccountName,
					RestartPolicy:      corev1.RestartPolicyNever,
					Containers: []corev1.Container{
						{
							Name:            "remediator",
							Image:           jobCfg.Image,
							ImagePullPolicy: pullPolicy,
							Command:         jobCfg.Command,
							Args:            jobCfg.Args,
						},
					},
				},
			},
		},
	}

	if err := r.client.Create(ctx, job); err != nil {
		return "", fmt.Errorf("create remediation job %s/%s: %w", job.Namespace, job.Name, err)
	}
	return fmt.Sprintf("created remediation job %s/%s", job.Namespace, job.Name), nil
}
