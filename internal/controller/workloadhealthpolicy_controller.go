/*
Copyright 2026 The OpsFlow Authors.
Licensed under the Apache License, Version 2.0.
*/

package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"sort"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	resiliencev1alpha1 "github.com/opsflow/opsflow-ha-operator/api/v1alpha1"
	"github.com/opsflow/opsflow-ha-operator/internal/dependency"
	"github.com/opsflow/opsflow-ha-operator/internal/metrics"
	"github.com/opsflow/opsflow-ha-operator/internal/notifier"
	"github.com/opsflow/opsflow-ha-operator/internal/prober"
	"github.com/opsflow/opsflow-ha-operator/internal/remediation"
)

const DefaultActiveLabelKey = "resilience.opsflow.io/role"

// WorkloadHealthPolicyReconciler reconciles a WorkloadHealthPolicy object.
type WorkloadHealthPolicyReconciler struct {
	client.Client
	Scheme     *runtime.Scheme
	Recorder   record.EventRecorder
	Prober     *prober.Manager
	Notifier   *notifier.Notifier
	Remediator *remediation.Remediator
	NowFunc    func() time.Time
}

// +kubebuilder:rbac:groups=resilience.opsflow.io,resources=workloadhealthpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=resilience.opsflow.io,resources=workloadhealthpolicies/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=resilience.opsflow.io,resources=workloadhealthpolicies/finalizers,verbs=update
// +kubebuilder:rbac:groups=resilience.opsflow.io,resources=notificationpolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=resilience.opsflow.io,resources=notificationpolicies/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;update;patch;delete
// +kubebuilder:rbac:groups="",resources=pods/exec,verbs=create
// +kubebuilder:rbac:groups="",resources=pods/log,verbs=get
// +kubebuilder:rbac:groups="",resources=secrets;services;nodes,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;create;delete
// +kubebuilder:rbac:groups="",resources=events,verbs=get;list;create;patch
// +kubebuilder:rbac:groups=apps,resources=deployments;statefulsets;daemonsets,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;delete

func (r *WorkloadHealthPolicyReconciler) now() time.Time {
	if r.NowFunc != nil {
		return r.NowFunc().UTC()
	}
	return time.Now().UTC()
}

func (r *WorkloadHealthPolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	var policy resiliencev1alpha1.WorkloadHealthPolicy
	if err := r.Get(ctx, req.NamespacedName, &policy); err != nil {
		if apierrors.IsNotFound(err) {
			if r.Prober != nil {
				r.Prober.Forget(req.Namespace, req.Name)
			}
			metrics.DeletePolicyMetrics(req.Namespace, req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	now := r.now()
	nowMeta := metav1.NewTime(now)
	prevStatus := *policy.Status.DeepCopy()

	var snap prober.PolicySnapshot
	if r.Prober != nil {
		var ok bool
		snap, ok = r.Prober.GetSnapshot(policy.Namespace, policy.Name)
		if !ok {
			snap, _ = r.Prober.ProbeOnce(ctx, &policy)
		}
	}

	// Load all policies for cross-namespace DAG evaluation, co-location checks, and blast-radius impact listing.
	var allPolicies resiliencev1alpha1.WorkloadHealthPolicyList
	if err := r.List(ctx, &allPolicies); err != nil {
		return ctrl.Result{}, err
	}
	policyMap := make(map[string]*resiliencev1alpha1.WorkloadHealthPolicy, len(allPolicies.Items))
	for i := range allPolicies.Items {
		p := &allPolicies.Items[i]
		policyMap[dependency.Key(p.Namespace, p.Name)] = p
	}
	dag := dependency.NewAnalyzer(allPolicies.Items)
	depEval := dag.Evaluate(&policy)

	// Evaluate raw health phase from probe snapshot.
	phase, message, failoverCompleted, failoverFrom, failoverTo, rtoMs := r.evaluatePhaseAndFailover(ctx, &policy, snap, policyMap, now)

	policy.Status.ReadyTargets = snap.ReadyTargets
	policy.Status.TotalTargets = snap.TotalTargets
	policy.Status.ObservedGeneration = policy.Generation

	// Handle ActiveStandby label patching when strategy == LabelPatch.
	if policy.Spec.Mode == resiliencev1alpha1.PolicyModeActiveStandby &&
		policy.Spec.Failover != nil &&
		policy.Spec.Failover.Strategy == resiliencev1alpha1.FailoverStrategyLabelPatch &&
		!snap.SplitBrain && snap.ActivePod != "" {
		if err := r.reconcileActiveStandbyLabels(ctx, &policy, snap); err != nil {
			logger.Error(err, "failed to patch ActiveStandby role labels")
		}
	}

	// Handle post-failover metrics, events, hooks, and alerting.
	if failoverCompleted {
		policy.Status.LastFailoverTime = &nowMeta
		policy.Status.LastFailoverDurationMs = rtoMs
		policy.Status.FailoverInProgressSince = nil
		policy.Status.PreviousActiveNode = failoverFrom

		metrics.FailoverTotal.WithLabelValues(policy.Namespace, policy.Name, failoverFrom, failoverTo).Inc()
		metrics.FailoverRTOSeconds.WithLabelValues(policy.Namespace, policy.Name).Set(float64(rtoMs) / 1000.0)

		failoverMsg := fmt.Sprintf("Active role switched from node %q to %q (pod=%s, RTO=%dms)", failoverFrom, failoverTo, snap.ActivePod, rtoMs)
		r.recordEvent(&policy, corev1.EventTypeWarning, "FailoverCompleted", failoverMsg)
		r.runPostFailoverHook(ctx, &policy, failoverFrom, failoverTo, rtoMs)
		r.dispatchAlert(ctx, &policy, notifier.AlertEvent{
			IncidentKey:        fmt.Sprintf("%s/%s:failover:%s->%s", policy.Namespace, policy.Name, failoverFrom, failoverTo),
			Status:             notifier.AlertStatusFiring,
			Severity:           resiliencev1alpha1.SeverityWarning,
			PolicyName:         policy.Name,
			PolicyNamespace:    policy.Namespace,
			Mode:               policy.Spec.Mode,
			Layer:              policy.Spec.Layer,
			Phase:              phase,
			ActiveNode:         failoverTo,
			PreviousActiveNode: failoverFrom,
			FailoverRTOMs:      rtoMs,
			Message:            failoverMsg,
			Timestamp:          now,
		})
	}

	// Prune sliding 1-hour remediation history even when healthy.
	prunedHistory := remediation.PruneHistory(policy.Status.RemediationHistory, now)
	policy.Status.RemediationHistory = prunedHistory
	policy.Status.RemediationCountLastHour = int32(len(prunedHistory))

	// Apply dependency-aware suppression if an upstream dependency has a blocking outage.
	if depEval.CycleDetected {
		message = fmt.Sprintf("%s [warning: dependency cycle detected: %s]", message, strings.Join(depEval.CyclePath, " -> "))
	} else if phase != resiliencev1alpha1.HealthPhaseHealthy && depEval.Suppressed {
		phase = resiliencev1alpha1.HealthPhaseSuppressed
		policy.Status.SuppressedBy = depEval.RootCauseKey
		message = fmt.Sprintf("Suppressed due to upstream root-cause outage %s (%s); local status: %s",
			depEval.RootCauseKey, depEval.RootCausePhase, snap.SummaryMessage)
	} else {
		policy.Status.SuppressedBy = ""
	}

	// Execute self-healing remediation if unhealthy and NOT suppressed.
	var evidenceRef, evidenceSummary string
	if phase != resiliencev1alpha1.HealthPhaseHealthy &&
		phase != resiliencev1alpha1.HealthPhaseSuppressed &&
		policy.Spec.Remediation != nil &&
		policy.Spec.Remediation.Enabled &&
		r.Remediator != nil {

		outcome, remErr := r.Remediator.Remediate(ctx, &policy, snap.UnhealthyPods, snap.ActivePod)
		policy.Status.RemediationHistory = outcome.UpdatedHistory
		policy.Status.RemediationCountLastHour = outcome.CountLastHour
		if outcome.EvidenceRef != "" {
			evidenceRef = outcome.EvidenceRef
			evidenceSummary = outcome.EvidenceSummary
			policy.Status.LastEvidenceRef = outcome.EvidenceRef
			r.recordEvent(&policy, corev1.EventTypeNormal, "EvidenceCaptured",
				fmt.Sprintf("Saved pre-remediation evidence to ConfigMap %s (%s)", outcome.EvidenceRef, outcome.EvidenceSummary))
		}

		if remErr != nil {
			logger.Error(remErr, "remediation execution failed")
			r.recordEvent(&policy, corev1.EventTypeWarning, "RemediationFailed", remErr.Error())
		} else if outcome.CircuitOpen {
			phase = resiliencev1alpha1.HealthPhaseCircuitOpen
			message = fmt.Sprintf("%s; %s", message, outcome.Message)
			if prevStatus.Phase != resiliencev1alpha1.HealthPhaseCircuitOpen {
				r.recordEvent(&policy, corev1.EventTypeWarning, "CircuitOpen", outcome.Message)
			}
		} else if outcome.Executed {
			phase = resiliencev1alpha1.HealthPhaseRecovering
			policy.Status.LastRemediationTime = &nowMeta
			policy.Status.LastRemediationAction = string(outcome.Action)
			policy.Status.EscalationStep = outcome.NextEscalationIndex
			message = fmt.Sprintf("%s; remediation: %s", message, outcome.Message)
			r.recordEvent(&policy, corev1.EventTypeNormal, "RemediationExecuted", outcome.Message)
		} else if outcome.InCooldown && prevStatus.Phase == resiliencev1alpha1.HealthPhaseRecovering {
			phase = resiliencev1alpha1.HealthPhaseRecovering
			message = fmt.Sprintf("%s; %s", message, outcome.Message)
		} else if outcome.Message != "" {
			message = fmt.Sprintf("%s (%s)", message, outcome.Message)
		}
	}

	policy.Status.Phase = phase
	policy.Status.Message = message

	// Update Prometheus health gauge (cleaning up any stale series if mode/layer changed).
	layerStr := string(policy.Spec.Layer)
	if layerStr == "" {
		layerStr = "Unspecified"
	}
	if phase == resiliencev1alpha1.HealthPhaseHealthy {
		metrics.SetWorkloadHealthStatus(policy.Namespace, policy.Name, string(policy.Spec.Mode), layerStr, 1)
	} else {
		metrics.SetWorkloadHealthStatus(policy.Namespace, policy.Name, string(policy.Spec.Mode), layerStr, 0)
	}

	// Track UnhealthySince for MTTR & send root-cause or recovery notifications.
	if phase == resiliencev1alpha1.HealthPhaseHealthy {
		policy.Status.EscalationStep = 0
		if prevStatus.UnhealthySince != nil {
			mttrSec := int64(now.Sub(prevStatus.UnhealthySince.Time).Seconds())
			if mttrSec < 0 {
				mttrSec = 0
			}
			policy.Status.UnhealthySince = nil
			// Only emit Resolved alert if the policy itself had an active incident (not merely Suppressed).
			if prevStatus.Phase != "" &&
				prevStatus.Phase != resiliencev1alpha1.HealthPhaseHealthy &&
				prevStatus.Phase != resiliencev1alpha1.HealthPhasePending &&
				prevStatus.Phase != resiliencev1alpha1.HealthPhaseSuppressed {
				recMsg := fmt.Sprintf("Policy %s/%s recovered to Healthy (MTTR=%ds)", policy.Namespace, policy.Name, mttrSec)
				r.recordEvent(&policy, corev1.EventTypeNormal, "PolicyRecovered", recMsg)
				r.dispatchAlert(ctx, &policy, notifier.AlertEvent{
					IncidentKey:     fmt.Sprintf("%s/%s:resolved", policy.Namespace, policy.Name),
					Status:          notifier.AlertStatusResolved,
					Severity:        resiliencev1alpha1.SeverityInfo,
					PolicyName:      policy.Name,
					PolicyNamespace: policy.Namespace,
					Mode:            policy.Spec.Mode,
					Layer:           policy.Spec.Layer,
					Phase:           resiliencev1alpha1.HealthPhaseHealthy,
					ActiveNode:      policy.Status.ActiveNode,
					FailoverRTOMs:   policy.Status.LastFailoverDurationMs,
					MTTRSeconds:     mttrSec,
					Message:         recMsg,
					Timestamp:       now,
				})
			}
		}
	} else {
		if policy.Status.UnhealthySince == nil {
			policy.Status.UnhealthySince = &nowMeta
		}
		// Suppress downstream alert noise: only notify on non-Suppressed failures!
		if phase != resiliencev1alpha1.HealthPhaseSuppressed {
			sev := severityForPhase(phase)
			impacted := findDependents(policy.Namespace, policy.Name, allPolicies.Items)
			alertMsg := message
			if len(impacted) > 0 {
				alertMsg = fmt.Sprintf("%s | Impacted downstream policies (%d): %s", message, len(impacted), strings.Join(impacted, ", "))
			}
			if prevStatus.Phase != phase {
				r.recordEvent(&policy, corev1.EventTypeWarning, string(phase), alertMsg)
			}
			r.dispatchAlert(ctx, &policy, notifier.AlertEvent{
				IncidentKey:      fmt.Sprintf("%s/%s:%s", policy.Namespace, policy.Name, phase),
				Status:           notifier.AlertStatusFiring,
				Severity:         sev,
				PolicyName:       policy.Name,
				PolicyNamespace:  policy.Namespace,
				Mode:             policy.Spec.Mode,
				Layer:            policy.Spec.Layer,
				Phase:            phase,
				ActiveNode:       policy.Status.ActiveNode,
				RootCause:        dependency.Key(policy.Namespace, policy.Name),
				ImpactedPolicies: impacted,
				EvidenceRef:      evidenceRef,
				EvidenceSummary:  evidenceSummary,
				Message:          alertMsg,
				Timestamp:        now,
			})
		}
	}

	updatePolicyConditions(&policy, phase, message)

	if !reflect.DeepEqual(prevStatus, policy.Status) {
		desiredStatus := policy.Status
		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var latest resiliencev1alpha1.WorkloadHealthPolicy
			if getErr := r.Get(ctx, req.NamespacedName, &latest); getErr != nil {
				return getErr
			}
			latest.Status = desiredStatus
			return r.Status().Update(ctx, &latest)
		})
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	// Requeue periodically as a safety net alongside async prober GenericEvents.
	requeueAfter := time.Duration(policy.Spec.Probe.IntervalSeconds) * time.Second
	if requeueAfter <= 0 {
		requeueAfter = 15 * time.Second
	}
	return ctrl.Result{RequeueAfter: requeueAfter}, nil
}

func (r *WorkloadHealthPolicyReconciler) evaluatePhaseAndFailover(
	_ context.Context,
	policy *resiliencev1alpha1.WorkloadHealthPolicy,
	snap prober.PolicySnapshot,
	policyMap map[string]*resiliencev1alpha1.WorkloadHealthPolicy,
	now time.Time,
) (phase resiliencev1alpha1.HealthPhase, msg string, failoverDone bool, fromNode string, toNode string, rtoMs int64) {
	nowMeta := metav1.NewTime(now)
	msg = snap.SummaryMessage

	switch policy.Spec.Mode {
	case resiliencev1alpha1.PolicyModeExternalEndpoint:
		if snap.ExternalHealthy {
			return resiliencev1alpha1.HealthPhaseHealthy, msg, false, "", "", 0
		}
		return resiliencev1alpha1.HealthPhaseCritical, msg, false, "", "", 0

	case resiliencev1alpha1.PolicyModeSingleton:
		if snap.TotalTargets > 0 && snap.ReadyTargets >= 1 && (!snap.ExternalChecked || snap.ExternalHealthy) {
			return resiliencev1alpha1.HealthPhaseHealthy, msg, false, "", "", 0
		}
		return resiliencev1alpha1.HealthPhaseCritical, msg, false, "", "", 0

	case resiliencev1alpha1.PolicyModeDistributed:
		// Check co-located ActiveStandby node requirement (e.g., Ingress hostPort:443 co-located with PBX VIP activeNode).
		if policy.Spec.CoLocatedWithPolicy != nil {
			coKey := dependency.ResolveRefKey(policy.Namespace, *policy.Spec.CoLocatedWithPolicy)
			if coPol, ok := policyMap[coKey]; ok && coPol.Status.ActiveNode != "" {
				activeNode := coPol.Status.ActiveNode
				healthyOnActiveNode := false
				for _, pr := range snap.PodResults {
					if pr.NodeName == activeNode && pr.Healthy {
						healthyOnActiveNode = true
						break
					}
				}
				if !healthyOnActiveNode {
					return resiliencev1alpha1.HealthPhaseCritical,
						fmt.Sprintf("CRITICAL: co-located pod on active node %q (tracked via %s) is unhealthy/missing; %s", activeNode, coKey, msg),
						false, "", "", 0
				}
			}
		}
		if snap.ExternalChecked && !snap.ExternalHealthy {
			return resiliencev1alpha1.HealthPhaseCritical, msg, false, "", "", 0
		}
		if snap.TotalTargets == 0 || snap.ReadyTargets == 0 {
			return resiliencev1alpha1.HealthPhaseCritical, msg, false, "", "", 0
		}
		if snap.ReadyTargets < snap.TotalTargets {
			return resiliencev1alpha1.HealthPhaseDegraded, msg, false, "", "", 0
		}
		return resiliencev1alpha1.HealthPhaseHealthy, msg, false, "", "", 0

	case resiliencev1alpha1.PolicyModeActiveStandby:
		detectSplit := true
		if policy.Spec.Failover != nil {
			detectSplit = policy.Spec.Failover.DetectSplitBrain
		}

		if snap.SplitBrain {
			if detectSplit {
				return resiliencev1alpha1.HealthPhaseCritical, msg, false, "", "", 0
			}
			return resiliencev1alpha1.HealthPhaseDegraded, msg, false, "", "", 0
		}

		if snap.NoActiveDetected {
			if policy.Status.FailoverInProgressSince == nil && policy.Status.ActiveNode != "" {
				policy.Status.FailoverInProgressSince = &nowMeta
				policy.Status.PreviousActiveNode = policy.Status.ActiveNode
			}
			policy.Status.ActivePod = ""
			policy.Status.ActiveNode = ""
			if snap.ReadyTargets == 0 || detectSplit {
				return resiliencev1alpha1.HealthPhaseCritical, msg, false, "", "", 0
			}
			return resiliencev1alpha1.HealthPhaseFailingOver, msg, false, "", "", 0
		}

		// Exactly 1 Active pod detected.
		prevNode := policy.Status.ActiveNode
		prevPod := policy.Status.ActivePod
		if policy.Status.FailoverInProgressSince != nil && policy.Status.PreviousActiveNode != "" {
			prevNode = policy.Status.PreviousActiveNode
		}

		if prevNode != "" && snap.ActiveNode != "" && prevNode != snap.ActiveNode {
			failoverDone = true
			fromNode = prevNode
			toNode = snap.ActiveNode
			if policy.Status.FailoverInProgressSince != nil {
				rtoMs = now.Sub(policy.Status.FailoverInProgressSince.Time).Milliseconds()
				if rtoMs < 1 {
					rtoMs = 1
				}
			} else {
				// Fast failover completed within a single probe interval: estimate from PodReady transition timestamps if available.
				rtoMs = estimateSubIntervalRTOMs(snap, prevNode, snap.ActivePod, now)
			}
		} else if prevNode == "" && prevPod != "" && prevPod != snap.ActivePod {
			failoverDone = true
			fromNode = prevPod
			toNode = snap.ActivePod
			if policy.Status.FailoverInProgressSince != nil {
				rtoMs = now.Sub(policy.Status.FailoverInProgressSince.Time).Milliseconds()
			}
		} else if policy.Status.FailoverInProgressSince != nil {
			// Recovered back on the same node after brief outage.
			policy.Status.FailoverInProgressSince = nil
		}

		policy.Status.ActivePod = snap.ActivePod
		policy.Status.ActiveNode = snap.ActiveNode

		if snap.ReadyTargets < snap.TotalTargets {
			return resiliencev1alpha1.HealthPhaseDegraded,
				fmt.Sprintf("%s (standby degraded: %d/%d healthy)", msg, snap.ReadyTargets, snap.TotalTargets),
				failoverDone, fromNode, toNode, rtoMs
		}
		return resiliencev1alpha1.HealthPhaseHealthy, msg, failoverDone, fromNode, toNode, rtoMs

	default:
		return resiliencev1alpha1.HealthPhasePending, "unknown policy mode", false, "", "", 0
	}
}

func (r *WorkloadHealthPolicyReconciler) reconcileActiveStandbyLabels(
	ctx context.Context,
	policy *resiliencev1alpha1.WorkloadHealthPolicy,
	snap prober.PolicySnapshot,
) error {
	labelKey := DefaultActiveLabelKey
	if policy.Spec.Failover != nil && policy.Spec.Failover.ActiveLabelKey != "" {
		labelKey = policy.Spec.Failover.ActiveLabelKey
	}

	for _, pr := range snap.PodResults {
		desired := "standby"
		if pr.Pod.Name == snap.ActivePod {
			desired = "active"
		}
		if pr.Pod.Labels != nil && pr.Pod.Labels[labelKey] == desired {
			continue
		}
		podCopy := pr.Pod.DeepCopy()
		orig := podCopy.DeepCopy()
		if podCopy.Labels == nil {
			podCopy.Labels = make(map[string]string)
		}
		podCopy.Labels[labelKey] = desired
		if err := r.Patch(ctx, podCopy, client.MergeFrom(orig)); err != nil {
			return err
		}
	}
	return nil
}

func (r *WorkloadHealthPolicyReconciler) runPostFailoverHook(
	ctx context.Context,
	policy *resiliencev1alpha1.WorkloadHealthPolicy,
	fromNode, toNode string,
	rtoMs int64,
) {
	if policy.Spec.Failover == nil || policy.Spec.Failover.PostFailoverHook == nil {
		return
	}
	hook := policy.Spec.Failover.PostFailoverHook
	logger := log.FromContext(ctx)

	if strings.TrimSpace(hook.WebhookURL) != "" {
		payload, _ := json.Marshal(map[string]interface{}{
			"policy":    policy.Name,
			"namespace": policy.Namespace,
			"fromNode":  fromNode,
			"toNode":    toNode,
			"rtoMs":     rtoMs,
			"timestamp": r.now().Format(time.RFC3339),
		})
		hc := &http.Client{Timeout: 5 * time.Second}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, hook.WebhookURL, bytes.NewReader(payload))
		if err == nil {
			req.Header.Set("Content-Type", "application/json")
			if resp, doErr := hc.Do(req); doErr == nil {
				_ = resp.Body.Close()
			} else {
				logger.Error(doErr, "postFailoverHook webhook failed")
			}
		}
	}

	if hook.Job != nil {
		ttl := int32(300)
		if hook.Job.TTLSecondsAfterFinished != nil {
			ttl = *hook.Job.TTLSecondsAfterFinished
		}
		pullPolicy := hook.Job.ImagePullPolicy
		if pullPolicy == "" {
			pullPolicy = corev1.PullIfNotPresent
		}
		backoff := int32(1)
		jobName := fmt.Sprintf("failover-hook-%s-%d", policy.Name, r.now().Unix())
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
						ServiceAccountName: hook.Job.ServiceAccountName,
						RestartPolicy:      corev1.RestartPolicyNever,
						Containers: []corev1.Container{
							{
								Name:            "post-failover-hook",
								Image:           hook.Job.Image,
								ImagePullPolicy: pullPolicy,
								Command:         hook.Job.Command,
								Args:            hook.Job.Args,
							},
						},
					},
				},
			},
		}
		if err := r.Create(ctx, job); err != nil {
			logger.Error(err, "failed to create postFailoverHook Job")
		}
	}
}

func (r *WorkloadHealthPolicyReconciler) dispatchAlert(
	ctx context.Context,
	policy *resiliencev1alpha1.WorkloadHealthPolicy,
	ev notifier.AlertEvent,
) {
	if r.Notifier == nil || policy.Spec.NotificationRef == nil {
		return
	}
	npNS := policy.Spec.NotificationRef.Namespace
	if npNS == "" {
		npNS = policy.Namespace
	}
	var np resiliencev1alpha1.NotificationPolicy
	if err := r.Get(ctx, types.NamespacedName{Namespace: npNS, Name: policy.Spec.NotificationRef.Name}, &np); err != nil {
		return
	}
	sent, _, err := r.Notifier.Notify(ctx, &np, ev)
	if err != nil {
		log.FromContext(ctx).Error(err, "notification delivery failed", "notificationPolicy", np.Name)
		return
	}
	if sent {
		nowMeta := metav1.NewTime(r.now())
		npKey := types.NamespacedName{Namespace: npNS, Name: policy.Spec.NotificationRef.Name}
		_ = retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var latest resiliencev1alpha1.NotificationPolicy
			if getErr := r.Get(ctx, npKey, &latest); getErr != nil {
				return getErr
			}
			latest.Status.LastSentTime = &nowMeta
			latest.Status.SentCount++
			return r.Status().Update(ctx, &latest)
		})
	}
}

// estimateSubIntervalRTOMs computes failover RTO from Kubernetes PodReady LastTransitionTime deltas
// when failover finishes between two consecutive probe ticks (FailoverInProgressSince == nil).
func estimateSubIntervalRTOMs(snap prober.PolicySnapshot, prevNode, newActivePod string, now time.Time) int64 {
	var tDown, tUp time.Time
	const recentWindow = 2 * time.Minute

	for i := range snap.PodResults {
		pod := &snap.PodResults[i].Pod
		for _, cond := range pod.Status.Conditions {
			if cond.Type != corev1.PodReady || cond.LastTransitionTime.IsZero() {
				continue
			}
			if pod.Name == newActivePod && cond.Status == corev1.ConditionTrue {
				if now.Sub(cond.LastTransitionTime.Time) <= recentWindow {
					tUp = cond.LastTransitionTime.Time
				}
			} else if pod.Spec.NodeName == prevNode && cond.Status == corev1.ConditionFalse {
				if now.Sub(cond.LastTransitionTime.Time) <= recentWindow && cond.LastTransitionTime.Time.After(tDown) {
					tDown = cond.LastTransitionTime.Time
				}
			}
		}
	}

	if !tDown.IsZero() && !tUp.IsZero() && tUp.After(tDown) {
		if ms := tUp.Sub(tDown).Milliseconds(); ms >= 1 {
			return ms
		}
	}
	return 1
}

func (r *WorkloadHealthPolicyReconciler) recordEvent(obj runtime.Object, eventType, reason, message string) {
	if r.Recorder != nil {
		r.Recorder.Event(obj, eventType, reason, message)
	}
}

func severityForPhase(phase resiliencev1alpha1.HealthPhase) resiliencev1alpha1.SeverityLevel {
	switch phase {
	case resiliencev1alpha1.HealthPhaseCritical,
		resiliencev1alpha1.HealthPhaseCircuitOpen,
		resiliencev1alpha1.HealthPhaseFailingOver:
		return resiliencev1alpha1.SeverityCritical
	case resiliencev1alpha1.HealthPhaseDegraded,
		resiliencev1alpha1.HealthPhaseRecovering:
		return resiliencev1alpha1.SeverityWarning
	default:
		return resiliencev1alpha1.SeverityInfo
	}
}

func findDependents(upstreamNS, upstreamName string, all []resiliencev1alpha1.WorkloadHealthPolicy) []string {
	targetKey := dependency.Key(upstreamNS, upstreamName)
	var dependents []string
	for i := range all {
		p := &all[i]
		for _, dep := range p.Spec.DependsOn {
			if dependency.ResolveRefKey(p.Namespace, dep) == targetKey {
				dependents = append(dependents, dependency.Key(p.Namespace, p.Name))
				break
			}
		}
	}
	sort.Strings(dependents)
	return dependents
}

func updatePolicyConditions(policy *resiliencev1alpha1.WorkloadHealthPolicy, phase resiliencev1alpha1.HealthPhase, msg string) {
	healthyStatus := metav1.ConditionFalse
	reason := string(phase)
	if reason == "" {
		reason = "Evaluating"
	}
	if phase == resiliencev1alpha1.HealthPhaseHealthy {
		healthyStatus = metav1.ConditionTrue
	}
	meta.SetStatusCondition(&policy.Status.Conditions, metav1.Condition{
		Type:               "Healthy",
		Status:             healthyStatus,
		ObservedGeneration: policy.Generation,
		Reason:             reason,
		Message:            msg,
	})
}

// SetupWithManager sets up the controller with the Manager, subscribing to async Prober events
// and cascading upstream/co-located policy updates to dependent policies.
func (r *WorkloadHealthPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	b := ctrl.NewControllerManagedBy(mgr).
		For(&resiliencev1alpha1.WorkloadHealthPolicy{}).
		Watches(
			&resiliencev1alpha1.WorkloadHealthPolicy{},
			handler.EnqueueRequestsFromMapFunc(r.enqueueDependentsAndCoLocated),
		)

	if r.Prober != nil {
		b = b.WatchesRawSource(source.Channel(r.Prober.Events(), &handler.EnqueueRequestForObject{}))
	}

	return b.Complete(r)
}

func (r *WorkloadHealthPolicyReconciler) enqueueDependentsAndCoLocated(ctx context.Context, obj client.Object) []reconcile.Request {
	changedKey := dependency.Key(obj.GetNamespace(), obj.GetName())
	var list resiliencev1alpha1.WorkloadHealthPolicyList
	if err := r.List(ctx, &list); err != nil {
		return nil
	}
	var reqs []reconcile.Request
	for i := range list.Items {
		p := &list.Items[i]
		if dependency.Key(p.Namespace, p.Name) == changedKey {
			continue
		}
		matched := false
		for _, dep := range p.Spec.DependsOn {
			if dependency.ResolveRefKey(p.Namespace, dep) == changedKey {
				matched = true
				break
			}
		}
		if !matched && p.Spec.CoLocatedWithPolicy != nil {
			if dependency.ResolveRefKey(p.Namespace, *p.Spec.CoLocatedWithPolicy) == changedKey {
				matched = true
			}
		}
		if matched {
			reqs = append(reqs, reconcile.Request{
				NamespacedName: types.NamespacedName{Namespace: p.Namespace, Name: p.Name},
			})
		}
	}
	return reqs
}
