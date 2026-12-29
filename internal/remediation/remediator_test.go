/*
Copyright 2026 The OpsFlow Authors.
Licensed under the Apache License, Version 2.0.
*/

package remediation

import (
	"context"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	resiliencev1alpha1 "github.com/opsflow/opsflow-ha-operator/api/v1alpha1"
	"github.com/opsflow/opsflow-ha-operator/internal/metrics"
)

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	metrics.Register()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := resiliencev1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestRemediator_OnDeleteStatefulSetGuardAndProtectActive(t *testing.T) {
	s := newTestScheme(t)
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "core-ha-a",
			Namespace: "realtime",
			Labels:    map[string]string{"app": "core-ha"},
		},
		Spec: appsv1.StatefulSetSpec{
			UpdateStrategy: appsv1.StatefulSetUpdateStrategy{
				Type: appsv1.OnDeleteStatefulSetStrategyType,
			},
		},
	}
	activePod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "core-ha-a-0", Namespace: "realtime"},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}

	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(sts, &activePod).Build()
	rem := New(cl)

	// 1. RolloutRestart alone on an OnDelete StatefulSet must be safely skipped.
	polOnlyRestart := &resiliencev1alpha1.WorkloadHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "core-ha", Namespace: "opsflow-system"},
		Spec: resiliencev1alpha1.WorkloadHealthPolicySpec{
			Mode: resiliencev1alpha1.PolicyModeActiveStandby,
			TargetRef: &resiliencev1alpha1.TargetReference{
				Namespace: "realtime",
				Kind:      "StatefulSet",
				Name:      "core-ha-a",
			},
			Remediation: &resiliencev1alpha1.RemediationSpec{
				Enabled: true,
				Actions: []resiliencev1alpha1.RemediationActionType{resiliencev1alpha1.RemediationRolloutRestart},
			},
		},
	}

	out, err := rem.Remediate(context.Background(), polOnlyRestart, []corev1.Pod{activePod}, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if out.Executed || !out.SkippedOnDeleteSTS {
		t.Fatalf("expected RolloutRestart to be skipped on OnDelete StatefulSet, got %+v", out)
	}

	// 2. Active pod must be protected when protectActivePod defaults to true.
	polDelete := polOnlyRestart.DeepCopy()
	polDelete.Spec.Remediation.Actions = []resiliencev1alpha1.RemediationActionType{resiliencev1alpha1.RemediationDeleteUnhealthyPod}
	out2, err := rem.Remediate(context.Background(), polDelete, []corev1.Pod{activePod}, "core-ha-a-0")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if out2.Executed || !out2.SkippedActivePod {
		t.Fatalf("expected active pod to be protected from deletion, got %+v", out2)
	}

	// 3. Fail-safe: when activePodName == "" (Active undetermined), running pods must ALSO be protected!
	runningPod := activePod.DeepCopy()
	runningPod.Status.ContainerStatuses = []corev1.ContainerStatus{
		{
			Name:  "engine",
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		},
	}
	out3, err := rem.Remediate(context.Background(), polDelete, []corev1.Pod{*runningPod}, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if out3.Executed || !out3.SkippedActivePod {
		t.Fatalf("expected undetermined-active running pod to be protected, got %+v", out3)
	}

	// 4. Conversely, a CrashLoopBackOff pod when activePodName == "" is genuinely dead and eligible for deletion.
	crashingPod := activePod.DeepCopy()
	crashingPod.Status.ContainerStatuses = []corev1.ContainerStatus{
		{
			Name:  "engine",
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
		},
	}
	out4, err := rem.Remediate(context.Background(), polDelete, []corev1.Pod{*crashingPod}, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !out4.Executed {
		t.Fatalf("expected crashing pod to be deleted even when activePodName is empty, got %+v", out4)
	}
}

func TestRemediator_StartupProbeDeferralAndCircuitBreaker(t *testing.T) {
	s := newTestScheme(t)
	startedFalse := false
	startingPod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "heavy-pod-0", Namespace: "app"},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{
				{
					Name:         "engine",
					Started:      &startedFalse,
					RestartCount: 0,
					State:        corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				},
			},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(&startingPod).Build()
	now := time.Date(2026, 12, 29, 13, 0, 0, 0, time.UTC)
	rem := New(cl).WithClock(func() time.Time { return now })

	pol := &resiliencev1alpha1.WorkloadHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "heavy-app", Namespace: "opsflow-system"},
		Spec: resiliencev1alpha1.WorkloadHealthPolicySpec{
			Mode: resiliencev1alpha1.PolicyModeDistributed,
			TargetRef: &resiliencev1alpha1.TargetReference{
				Namespace: "app",
				Kind:      "Pod",
				Name:      "heavy-pod-0",
			},
			Remediation: &resiliencev1alpha1.RemediationSpec{
				Enabled:            true,
				CooldownSeconds:    60,
				MaxAttemptsPerHour: 2,
				Actions:            []resiliencev1alpha1.RemediationActionType{resiliencev1alpha1.RemediationDeleteUnhealthyPod},
			},
		},
	}

	// Pod still in startupProbe must be deferred.
	out, err := rem.Remediate(context.Background(), pol, []corev1.Pod{startingPod}, "")
	if err != nil || out.Executed || !out.DeferredForStartup {
		t.Fatalf("expected startupProbe deferral, got out=%+v err=%v", out, err)
	}

	// Once startup completes (Started=true) and 2 actions already occurred in last hour, CircuitOpen triggers.
	startedTrue := true
	startingPod.Status.ContainerStatuses[0].Started = &startedTrue
	pol.Status.RemediationHistory = []metav1.Time{
		metav1.NewTime(now.Add(-30 * time.Minute)),
		metav1.NewTime(now.Add(-10 * time.Minute)),
	}
	out2, err := rem.Remediate(context.Background(), pol, []corev1.Pod{startingPod}, "")
	if err != nil || !out2.CircuitOpen || out2.Executed {
		t.Fatalf("expected CircuitOpen after reaching maxAttemptsPerHour=2, got out=%+v err=%v", out2, err)
	}
}
