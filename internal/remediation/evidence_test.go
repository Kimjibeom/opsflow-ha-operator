/*
Copyright 2026 The OpsFlow Authors.
Licensed under the Apache License, Version 2.0.
*/

package remediation

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	resiliencev1alpha1 "github.com/opsflow/opsflow-ha-operator/api/v1alpha1"
)

type mockLogFetcher struct {
	logs     map[string]string
	prevLogs map[string]string
}

func (m *mockLogFetcher) GetPodLogs(_ context.Context, _, podName, containerName string, _ int64, previous bool) (string, error) {
	key := fmt.Sprintf("%s/%s", podName, containerName)
	if previous {
		if v, ok := m.prevLogs[key]; ok {
			return v, nil
		}
		return "", fmt.Errorf("no previous logs")
	}
	if v, ok := m.logs[key]; ok {
		return v, nil
	}
	return "", fmt.Errorf("no logs")
}

func TestRemediator_PreDeletionEvidenceCaptureAndPruning(t *testing.T) {
	s := newTestScheme(t)
	now := time.Date(2026, 12, 30, 11, 0, 0, 0, time.UTC)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "api-bad-0", Namespace: "backend"},
		Spec: corev1.PodSpec{
			NodeName:   "node-1",
			Containers: []corev1.Container{{Name: "api"}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.233.1.50",
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionFalse, Reason: "ContainersNotReady"},
			},
			ContainerStatuses: []corev1.ContainerStatus{
				{
					Name:         "api",
					Ready:        false,
					RestartCount: 2,
					State:        corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
					LastTerminationState: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{Reason: "OOMKilled", ExitCode: 137},
					},
				},
			},
		},
	}

	ev := &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: "api-bad-ev1", Namespace: "backend"},
		InvolvedObject: corev1.ObjectReference{Name: "api-bad-0", Namespace: "backend"},
		Type:           corev1.EventTypeWarning,
		Reason:         "BackOff",
		Message:        "Back-off restarting failed container api",
		Count:          3,
		LastTimestamp:  metav1.NewTime(now.Add(-5 * time.Second)),
	}

	// Pre-populate 2 older evidence ConfigMaps so maxRetainedPerPolicy=2 prunes the oldest.
	oldCM1 := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "evidence-web-api-20261230-100000",
			Namespace:         "opsflow-system",
			CreationTimestamp: metav1.NewTime(now.Add(-60 * time.Minute)),
			Labels: map[string]string{
				LabelEvidence:       "true",
				LabelEvidencePolicy: "web-api",
			},
		},
	}
	oldCM2 := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "evidence-web-api-20261230-103000",
			Namespace:         "opsflow-system",
			CreationTimestamp: metav1.NewTime(now.Add(-30 * time.Minute)),
			Labels: map[string]string{
				LabelEvidence:       "true",
				LabelEvidencePolicy: "web-api",
			},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(pod, ev, oldCM1, oldCM2).Build()
	fetcher := &mockLogFetcher{
		logs:     map[string]string{"api-bad-0/api": "2026-12-30T10:59:58Z ERROR fatal: out of memory\n"},
		prevLogs: map[string]string{"api-bad-0/api": "2026-12-30T10:59:10Z PANIC heap exhausted\n"},
	}

	rem := New(cl).WithClock(func() time.Time { return now }).WithLogFetcher(fetcher)
	pol := &resiliencev1alpha1.WorkloadHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "web-api", Namespace: "opsflow-system"},
		Spec: resiliencev1alpha1.WorkloadHealthPolicySpec{
			Mode: resiliencev1alpha1.PolicyModeDistributed,
			TargetRef: &resiliencev1alpha1.TargetReference{
				Namespace: "backend",
				Kind:      "Deployment",
				Name:      "web-api",
			},
			Remediation: &resiliencev1alpha1.RemediationSpec{
				Enabled:            true,
				CooldownSeconds:    60,
				MaxAttemptsPerHour: 3,
				Actions:            []resiliencev1alpha1.RemediationActionType{resiliencev1alpha1.RemediationDeleteUnhealthyPod},
				CaptureEvidence: &resiliencev1alpha1.EvidenceCaptureSpec{
					TailLines:            50,
					MaxRetainedPerPolicy: 2,
				},
			},
		},
	}

	out, err := rem.Remediate(context.Background(), pol, []corev1.Pod{*pod}, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !out.Executed {
		t.Fatalf("expected remediation to execute, got %+v", out)
	}
	if out.EvidenceRef == "" || !strings.HasPrefix(out.EvidenceRef, "opsflow-system/evidence-web-api-") {
		t.Fatalf("expected evidence ConfigMap ref, got %q", out.EvidenceRef)
	}
	if !strings.Contains(out.EvidenceSummary, "CrashLoopBackOff") || !strings.Contains(out.EvidenceSummary, "out of memory") {
		t.Fatalf("expected evidence summary to include reason and last log line, got %q", out.EvidenceSummary)
	}

	// Verify ConfigMap contents and retention pruning (should keep 2: oldCM2 + new one, pruning oldCM1).
	var cmList corev1.ConfigMapList
	if err := cl.List(context.Background(), &cmList, client.InNamespace("opsflow-system"), client.MatchingLabels{
		LabelEvidence:       "true",
		LabelEvidencePolicy: "web-api",
	}); err != nil {
		t.Fatal(err)
	}
	if len(cmList.Items) != 2 {
		t.Fatalf("expected 2 retained evidence ConfigMaps after pruning, got %d", len(cmList.Items))
	}

	var newCM *corev1.ConfigMap
	for i := range cmList.Items {
		if cmList.Items[i].Name == "evidence-web-api-20261230-100000" {
			t.Fatalf("expected oldest evidence ConfigMap to be pruned, but it still exists")
		}
		if cmList.Items[i].Name == "evidence-web-api-20261230-110000" {
			newCM = &cmList.Items[i]
		}
	}
	if newCM == nil {
		t.Fatalf("expected newly created evidence ConfigMap not found")
	}
	if !strings.Contains(newCM.Data["summary.txt"], "OOMKilled") {
		t.Fatalf("expected summary.txt to include OOMKilled, got %q", newCM.Data["summary.txt"])
	}
	if !strings.Contains(newCM.Data["events.txt"], "BackOff") {
		t.Fatalf("expected events.txt to include BackOff event, got %q", newCM.Data["events.txt"])
	}
	if !strings.Contains(newCM.Data["logs-api.txt"], "out of memory") {
		t.Fatalf("expected logs-api.txt to include current logs, got %q", newCM.Data["logs-api.txt"])
	}
	if !strings.Contains(newCM.Data["logs-api-previous.txt"], "heap exhausted") {
		t.Fatalf("expected logs-api-previous.txt to include previous logs, got %q", newCM.Data["logs-api-previous.txt"])
	}

	// Verify opt-out (CaptureEvidence.Enabled = false) skips creating ConfigMaps.
	disabled := false
	pod2 := pod.DeepCopy()
	pod2.Name = "api-bad-1"
	pod2.ResourceVersion = ""
	if err := cl.Create(context.Background(), pod2); err != nil {
		t.Fatal(err)
	}
	polDisabled := pol.DeepCopy()
	polDisabled.Spec.Remediation.CaptureEvidence.Enabled = &disabled
	out2, err := rem.Remediate(context.Background(), polDisabled, []corev1.Pod{*pod2}, "")
	if err != nil || !out2.Executed || out2.EvidenceRef != "" {
		t.Fatalf("expected disabled evidence capture to skip ConfigMap, got out=%+v err=%v", out2, err)
	}
}
