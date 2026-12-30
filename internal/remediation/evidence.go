/*
Copyright 2026 The OpsFlow Authors.
Licensed under the Apache License, Version 2.0.
*/

package remediation

import (
	"context"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	resiliencev1alpha1 "github.com/opsflow/opsflow-ha-operator/api/v1alpha1"
)

const (
	LabelEvidence        = "resilience.opsflow.io/evidence"
	LabelEvidencePolicy  = "resilience.opsflow.io/policy"
	LabelTargetNamespace = "resilience.opsflow.io/target-namespace"
	LabelTargetPod       = "resilience.opsflow.io/target-pod"

	defaultEvidenceTailLines   int64 = 80
	defaultEvidenceMaxRetained int32 = 5
	maxEvidenceLogBytes        int64 = 32 * 1024 // 32 KiB per container log stream
	evidenceCaptureTimeout           = 4 * time.Second
)

// PodLogFetcher abstracts reading pod container logs (real K8s clientset in cluster, mockable in tests).
type PodLogFetcher interface {
	GetPodLogs(ctx context.Context, namespace, podName, containerName string, tailLines int64, previous bool) (string, error)
}

// KubePodLogFetcher fetches container logs via the Kubernetes CoreV1 pods/log API.
type KubePodLogFetcher struct {
	clientset kubernetes.Interface
}

// NewKubePodLogFetcher builds a KubePodLogFetcher from a rest.Config.
func NewKubePodLogFetcher(cfg *rest.Config) (*KubePodLogFetcher, error) {
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &KubePodLogFetcher{clientset: cs}, nil
}

func (f *KubePodLogFetcher) GetPodLogs(ctx context.Context, namespace, podName, containerName string, tailLines int64, previous bool) (string, error) {
	if tailLines <= 0 {
		tailLines = defaultEvidenceTailLines
	}
	limitBytes := maxEvidenceLogBytes
	opts := &corev1.PodLogOptions{
		Container:  containerName,
		TailLines:  &tailLines,
		LimitBytes: &limitBytes,
		Previous:   previous,
		Timestamps: true,
	}
	stream, err := f.clientset.CoreV1().Pods(namespace).GetLogs(podName, opts).Stream(ctx)
	if err != nil {
		return "", err
	}
	defer stream.Close()

	data, err := io.ReadAll(io.LimitReader(stream, maxEvidenceLogBytes))
	if err != nil {
		return "", err
	}
	return string(data), nil
}

// EvidenceReport summarizes a captured pre-remediation forensic ConfigMap.
type EvidenceReport struct {
	ConfigMapRef string
	Summary      string
}

// capturePreDeletionEvidence collects pod status, termination reasons, recent K8s events, and trailing container logs
// into a ConfigMap in the policy namespace immediately before deleting an unhealthy pod.
// It is strictly best-effort with a short timeout so evidence collection never blocks or fails remediation.
func (r *Remediator) capturePreDeletionEvidence(
	ctx context.Context,
	policy *resiliencev1alpha1.WorkloadHealthPolicy,
	pod *corev1.Pod,
	now time.Time,
) *EvidenceReport {
	var spec *resiliencev1alpha1.EvidenceCaptureSpec
	if policy.Spec.Remediation != nil {
		spec = policy.Spec.Remediation.CaptureEvidence
	}
	if spec != nil && spec.Enabled != nil && !*spec.Enabled {
		return nil
	}

	tailLines := defaultEvidenceTailLines
	maxRetained := defaultEvidenceMaxRetained
	if spec != nil {
		if spec.TailLines > 0 {
			tailLines = spec.TailLines
		}
		if spec.MaxRetainedPerPolicy > 0 {
			maxRetained = spec.MaxRetainedPerPolicy
		}
	}

	capCtx, cancel := context.WithTimeout(ctx, evidenceCaptureTimeout)
	defer cancel()

	data := make(map[string]string)

	// 1. Build structured summary of pod conditions and container/termination states.
	var summaryBuf strings.Builder
	var shortReasons []string

	fmt.Fprintf(&summaryBuf, "CapturedAt: %s\n", now.UTC().Format(time.RFC3339))
	fmt.Fprintf(&summaryBuf, "Policy: %s/%s\n", policy.Namespace, policy.Name)
	fmt.Fprintf(&summaryBuf, "TargetPod: %s/%s\n", pod.Namespace, pod.Name)
	fmt.Fprintf(&summaryBuf, "Node: %s\n", pod.Spec.NodeName)
	fmt.Fprintf(&summaryBuf, "PodIP: %s\n", pod.Status.PodIP)
	fmt.Fprintf(&summaryBuf, "Phase: %s\n\n", pod.Status.Phase)

	summaryBuf.WriteString("[Pod Conditions]\n")
	for _, cond := range pod.Status.Conditions {
		fmt.Fprintf(&summaryBuf, "- %s=%s (reason=%s, message=%s)\n", cond.Type, cond.Status, cond.Reason, cond.Message)
	}

	summaryBuf.WriteString("\n[Container Statuses]\n")
	for _, cs := range pod.Status.ContainerStatuses {
		stateDesc := describeContainerState(cs.State)
		lastTermDesc := describeContainerState(cs.LastTerminationState)
		fmt.Fprintf(&summaryBuf, "- %s: ready=%t restarts=%d state=%s", cs.Name, cs.Ready, cs.RestartCount, stateDesc)
		if lastTermDesc != "none" {
			fmt.Fprintf(&summaryBuf, " lastTerminated=%s", lastTermDesc)
		}
		summaryBuf.WriteString("\n")

		if cs.State.Waiting != nil && cs.State.Waiting.Reason != "" {
			shortReasons = append(shortReasons, fmt.Sprintf("%s:%s", cs.Name, cs.State.Waiting.Reason))
		} else if cs.State.Terminated != nil {
			shortReasons = append(shortReasons, fmt.Sprintf("%s:%s(exit=%d)", cs.Name, cs.State.Terminated.Reason, cs.State.Terminated.ExitCode))
		} else if cs.LastTerminationState.Terminated != nil {
			shortReasons = append(shortReasons, fmt.Sprintf("%s:last=%s(exit=%d)", cs.Name, cs.LastTerminationState.Terminated.Reason, cs.LastTerminationState.Terminated.ExitCode))
		}
	}

	// 2. Collect recent Kubernetes events for the target pod.
	eventsText, latestEvent := r.collectPodEvents(capCtx, pod.Namespace, pod.Name)
	if eventsText != "" {
		data["events.txt"] = eventsText
		summaryBuf.WriteString("\n[Recent Events]\n")
		summaryBuf.WriteString(eventsText)
	}
	if latestEvent != "" {
		shortReasons = append(shortReasons, "event="+latestEvent)
	}

	// 3. Fetch trailing logs (current + previous if restarted) for each container.
	var logSnippet string
	if r.logFetcher != nil {
		restarted := make(map[string]int32, len(pod.Status.ContainerStatuses))
		for _, cs := range pod.Status.ContainerStatuses {
			restarted[cs.Name] = cs.RestartCount
		}

		containers := make([]string, 0, len(pod.Spec.Containers))
		for _, c := range pod.Spec.Containers {
			containers = append(containers, c.Name)
		}
		if len(containers) == 0 {
			for _, cs := range pod.Status.ContainerStatuses {
				containers = append(containers, cs.Name)
			}
		}

		for _, cName := range containers {
			if logs, err := r.logFetcher.GetPodLogs(capCtx, pod.Namespace, pod.Name, cName, tailLines, false); err == nil && strings.TrimSpace(logs) != "" {
				key := sanitizeConfigMapKey("logs-" + cName + ".txt")
				data[key] = logs
				if logSnippet == "" {
					logSnippet = lastNonEmptyLine(logs, 180)
				}
			}
			if restarted[cName] > 0 {
				if prevLogs, err := r.logFetcher.GetPodLogs(capCtx, pod.Namespace, pod.Name, cName, tailLines, true); err == nil && strings.TrimSpace(prevLogs) != "" {
					key := sanitizeConfigMapKey("logs-" + cName + "-previous.txt")
					data[key] = prevLogs
					if logSnippet == "" {
						logSnippet = lastNonEmptyLine(prevLogs, 180)
					}
				}
			}
		}
	}

	data["summary.txt"] = summaryBuf.String()

	// 4. Persist as a ConfigMap in the policy namespace.
	cmName := buildEvidenceConfigMapName(policy.Name, now)
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cmName,
			Namespace: policy.Namespace,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by": "opsflow-ha-operator",
				LabelEvidence:                  "true",
				LabelEvidencePolicy:            truncateLabel(policy.Name),
				LabelTargetNamespace:           truncateLabel(pod.Namespace),
				LabelTargetPod:                 truncateLabel(pod.Name),
			},
			Annotations: map[string]string{
				"resilience.opsflow.io/captured-at": now.UTC().Format(time.RFC3339),
			},
		},
		Data: data,
	}

	if err := r.client.Create(capCtx, cm); err != nil {
		// Retry once with millisecond suffix in case two captures land in the same second.
		cm.Name = buildEvidenceConfigMapName(policy.Name, now.Add(time.Second))
		if err2 := r.client.Create(capCtx, cm); err2 != nil {
			return nil
		}
	}

	// 5. Auto-prune oldest evidence ConfigMaps beyond maxRetainedPerPolicy.
	r.pruneOldEvidenceConfigMaps(capCtx, policy.Namespace, policy.Name, maxRetained)

	// 6. Build concise one-line summary for K8s Events and Webhook/Slack alerts.
	var parts []string
	if len(shortReasons) > 0 {
		parts = append(parts, strings.Join(shortReasons, ", "))
	}
	if logSnippet != "" {
		parts = append(parts, fmt.Sprintf("lastLog=%q", logSnippet))
	}
	summary := strings.Join(parts, " | ")
	if summary == "" {
		summary = fmt.Sprintf("pod=%s/%s phase=%s", pod.Namespace, pod.Name, pod.Status.Phase)
	}

	return &EvidenceReport{
		ConfigMapRef: fmt.Sprintf("%s/%s", cm.Namespace, cm.Name),
		Summary:      summary,
	}
}

func (r *Remediator) collectPodEvents(ctx context.Context, namespace, podName string) (string, string) {
	var evList corev1.EventList
	if err := r.client.List(ctx, &evList, client.InNamespace(namespace)); err != nil {
		return "", ""
	}

	var matching []corev1.Event
	for _, ev := range evList.Items {
		if ev.InvolvedObject.Name == podName {
			matching = append(matching, ev)
		}
	}
	if len(matching) == 0 {
		return "", ""
	}

	sort.Slice(matching, func(i, j int) bool {
		ti := eventTimestamp(matching[i])
		tj := eventTimestamp(matching[j])
		return ti.Before(tj)
	})
	if len(matching) > 15 {
		matching = matching[len(matching)-15:]
	}

	var buf strings.Builder
	for _, ev := range matching {
		ts := eventTimestamp(ev).UTC().Format(time.RFC3339)
		fmt.Fprintf(&buf, "%s [%s/%s] (x%d) %s\n", ts, ev.Type, ev.Reason, ev.Count, strings.TrimSpace(ev.Message))
	}
	last := matching[len(matching)-1]
	latestSummary := fmt.Sprintf("%s: %s", last.Reason, truncateString(strings.TrimSpace(last.Message), 120))
	return buf.String(), latestSummary
}

func (r *Remediator) pruneOldEvidenceConfigMaps(ctx context.Context, namespace, policyName string, maxRetained int32) {
	if maxRetained <= 0 {
		return
	}
	var list corev1.ConfigMapList
	err := r.client.List(ctx, &list,
		client.InNamespace(namespace),
		client.MatchingLabels{
			LabelEvidence:       "true",
			LabelEvidencePolicy: truncateLabel(policyName),
		},
	)
	if err != nil || int32(len(list.Items)) <= maxRetained {
		return
	}

	sort.Slice(list.Items, func(i, j int) bool {
		ti := evidenceTimestamp(&list.Items[i])
		tj := evidenceTimestamp(&list.Items[j])
		if ti.Equal(tj) {
			return list.Items[i].Name < list.Items[j].Name
		}
		return ti.Before(tj)
	})

	excess := len(list.Items) - int(maxRetained)
	for i := 0; i < excess; i++ {
		_ = r.client.Delete(ctx, &list.Items[i])
	}
}

func evidenceTimestamp(cm *corev1.ConfigMap) time.Time {
	if cm.Annotations != nil {
		if raw, ok := cm.Annotations["resilience.opsflow.io/captured-at"]; ok {
			if parsed, err := time.Parse(time.RFC3339, raw); err == nil {
				return parsed
			}
		}
	}
	return cm.CreationTimestamp.Time
}

func describeContainerState(st corev1.ContainerState) string {
	switch {
	case st.Running != nil:
		return "Running"
	case st.Waiting != nil:
		if st.Waiting.Message != "" {
			return fmt.Sprintf("Waiting(%s: %s)", st.Waiting.Reason, truncateString(st.Waiting.Message, 80))
		}
		return fmt.Sprintf("Waiting(%s)", st.Waiting.Reason)
	case st.Terminated != nil:
		return fmt.Sprintf("Terminated(reason=%s, exitCode=%d)", st.Terminated.Reason, st.Terminated.ExitCode)
	default:
		return "none"
	}
}

func eventTimestamp(ev corev1.Event) time.Time {
	if !ev.LastTimestamp.IsZero() {
		return ev.LastTimestamp.Time
	}
	if !ev.EventTime.IsZero() {
		return ev.EventTime.Time
	}
	return ev.CreationTimestamp.Time
}

func buildEvidenceConfigMapName(policyName string, now time.Time) string {
	ts := now.UTC().Format("20060102-150405")
	// Max K8s name length is 63; "evidence-" (9) + "-" (1) + ts (15) = 25 chars overhead -> 38 chars for policyName.
	base := strings.ToLower(policyName)
	if len(base) > 38 {
		base = strings.TrimRight(base[:38], "-.")
	}
	return fmt.Sprintf("evidence-%s-%s", base, ts)
}

func sanitizeConfigMapKey(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

func truncateLabel(s string) string {
	if len(s) <= 63 {
		return s
	}
	return strings.TrimRight(s[:63], "-._")
}

func truncateString(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}

func lastNonEmptyLine(s string, maxLen int) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		trimmed := strings.TrimSpace(lines[i])
		if trimmed != "" {
			return truncateString(trimmed, maxLen)
		}
	}
	return ""
}
