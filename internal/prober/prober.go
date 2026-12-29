/*
Copyright 2026 The OpsFlow Authors.
Licensed under the Apache License, Version 2.0.
*/

package prober

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"

	resiliencev1alpha1 "github.com/opsflow/opsflow-ha-operator/api/v1alpha1"
)

// PodExecutor abstracts command execution inside containers (SPDY remotecommand in cluster, mockable in tests).
type PodExecutor interface {
	ExecInPod(ctx context.Context, namespace, podName, containerName string, command []string) (stdout string, stderr string, err error)
}

// KubePodExecutor executes commands inside Kubernetes pods via the apiserver /exec subresource.
type KubePodExecutor struct {
	config    *rest.Config
	clientset kubernetes.Interface
}

// NewKubePodExecutor constructs a real Kubernetes pod executor from a rest.Config.
func NewKubePodExecutor(cfg *rest.Config) (*KubePodExecutor, error) {
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &KubePodExecutor{
		config:    cfg,
		clientset: cs,
	}, nil
}

func (k *KubePodExecutor) ExecInPod(ctx context.Context, namespace, podName, containerName string, command []string) (string, string, error) {
	req := k.clientset.CoreV1().RESTClient().Post().
		Resource("pods").
		Name(podName).
		Namespace(namespace).
		SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{
			Container: containerName,
			Command:   command,
			Stdin:     false,
			Stdout:    true,
			Stderr:    true,
			TTY:       false,
		}, scheme.ParameterCodec)

	exec, err := remotecommand.NewSPDYExecutor(k.config, http.MethodPost, req.URL())
	if err != nil {
		return "", "", err
	}
	var stdout, stderr bytes.Buffer
	err = exec.StreamWithContext(ctx, remotecommand.StreamOptions{
		Stdout: &stdout,
		Stderr: &stderr,
	})
	return stdout.String(), stderr.String(), err
}

// PodHealthResult captures probe and role state for an individual Pod.
type PodHealthResult struct {
	Pod       corev1.Pod
	Healthy   bool
	IsActive  bool
	NodeName  string
	Reason    string
}

// PolicySnapshot stores the latest asynchronous health evaluation of a WorkloadHealthPolicy.
type PolicySnapshot struct {
	EvaluatedAt             time.Time
	ReadyTargets            int32
	TotalTargets            int32
	PodResults              []PodHealthResult
	UnhealthyPods           []corev1.Pod
	ActivePods              []corev1.Pod
	ActivePod               string
	ActiveNode              string
	SplitBrain              bool
	NoActiveDetected        bool
	ExternalChecked         bool
	ExternalHealthy         bool
	ExternalReadyCount      int32
	ExternalTotalCount      int32
	SummaryMessage          string
}

type targetStreak struct {
	initialized   bool
	healthy       bool
	failStreak    int32
	successStreak int32
}

type policySchedule struct {
	nextRun time.Time
	running bool
}

// Manager runs an asynchronous worker pool that probes WorkloadHealthPolicies in the background
// and emits GenericEvents to the controller whenever health or active-role state changes.
type Manager struct {
	client     client.Reader
	executor   PodExecutor
	workers    int
	tickPeriod time.Duration
	eventCh    chan event.GenericEvent

	mu        sync.RWMutex
	snapshots map[string]PolicySnapshot
	streaks   map[string]*targetStreak
	schedules map[string]*policySchedule
}

// NewManager creates an asynchronous background prober manager.
func NewManager(reader client.Reader, executor PodExecutor, workers int) *Manager {
	if workers <= 0 {
		workers = 8
	}
	return &Manager{
		client:     reader,
		executor:   executor,
		workers:    workers,
		tickPeriod: 1 * time.Second,
		eventCh:    make(chan event.GenericEvent, 512),
		snapshots:  make(map[string]PolicySnapshot),
		streaks:    make(map[string]*targetStreak),
		schedules:  make(map[string]*policySchedule),
	}
}

// WithTickPeriod customizes scheduler tick resolution (useful for fast tests).
func (m *Manager) WithTickPeriod(d time.Duration) *Manager {
	if d > 0 {
		m.tickPeriod = d
	}
	return m
}

// Events returns the GenericEvent stream watched by WorkloadHealthPolicyReconciler.
func (m *Manager) Events() <-chan event.GenericEvent {
	return m.eventCh
}

// GetSnapshot retrieves the latest cached probe result for a policy.
func (m *Manager) GetSnapshot(namespace, name string) (PolicySnapshot, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	snap, ok := m.snapshots[policyKey(namespace, name)]
	return snap, ok
}

// Forget removes cached state when a WorkloadHealthPolicy is deleted.
func (m *Manager) Forget(namespace, name string) {
	key := policyKey(namespace, name)
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.snapshots, key)
	delete(m.schedules, key)
	prefix := key + "|"
	for k := range m.streaks {
		if strings.HasPrefix(k, prefix) {
			delete(m.streaks, k)
		}
	}
}

// Start implements controller-runtime manager.Runnable.
func (m *Manager) Start(ctx context.Context) error {
	logger := log.FromContext(ctx).WithName("prober-manager")
	logger.Info("starting asynchronous health prober worker pool", "workers", m.workers)

	jobCh := make(chan resiliencev1alpha1.WorkloadHealthPolicy, m.workers*4)
	var wg sync.WaitGroup

	for i := 0; i < m.workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case pol, ok := <-jobCh:
					if !ok {
						return
					}
					m.runPolicyJob(ctx, &pol)
				}
			}
		}()
	}

	ticker := time.NewTicker(m.tickPeriod)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			close(jobCh)
			wg.Wait()
			logger.Info("stopped asynchronous health prober worker pool")
			return nil
		case <-ticker.C:
			m.dispatchDuePolicies(ctx, jobCh)
		}
	}
}

func (m *Manager) dispatchDuePolicies(ctx context.Context, jobCh chan<- resiliencev1alpha1.WorkloadHealthPolicy) {
	var list resiliencev1alpha1.WorkloadHealthPolicyList
	if err := m.client.List(ctx, &list); err != nil {
		return
	}

	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()

	for i := range list.Items {
		pol := list.Items[i]
		key := policyKey(pol.Namespace, pol.Name)
		sched, exists := m.schedules[key]
		if !exists {
			sched = &policySchedule{}
			m.schedules[key] = sched
		}
		if sched.running || now.Before(sched.nextRun) {
			continue
		}
		interval := time.Duration(pol.Spec.Probe.IntervalSeconds) * time.Second
		if interval <= 0 {
			interval = 10 * time.Second
		}
		sched.running = true
		sched.nextRun = now.Add(interval)

		select {
		case jobCh <- pol:
		default:
			// Queue full; allow retry on next tick.
			sched.running = false
			sched.nextRun = now
		}
	}
}

func (m *Manager) runPolicyJob(ctx context.Context, pol *resiliencev1alpha1.WorkloadHealthPolicy) {
	key := policyKey(pol.Namespace, pol.Name)
	defer func() {
		m.mu.Lock()
		if sched, ok := m.schedules[key]; ok {
			sched.running = false
		}
		m.mu.Unlock()
	}()

	_, changed := m.ProbeOnce(ctx, pol)
	if changed {
		evObj := &resiliencev1alpha1.WorkloadHealthPolicy{
			ObjectMeta: metav1.ObjectMeta{
				Name:      pol.Name,
				Namespace: pol.Namespace,
			},
		}
		select {
		case m.eventCh <- event.GenericEvent{Object: evObj}:
		default:
		}
	}
}

// ProbeOnce synchronously evaluates a single WorkloadHealthPolicy, updates the snapshot cache,
// and reports whether observable health or active-role state changed.
func (m *Manager) ProbeOnce(ctx context.Context, pol *resiliencev1alpha1.WorkloadHealthPolicy) (PolicySnapshot, bool) {
	timeoutSec := pol.Spec.Probe.TimeoutSeconds
	if timeoutSec <= 0 {
		timeoutSec = 5
	}
	probeCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutSec)*time.Second)
	defer cancel()

	var snap PolicySnapshot
	snap.EvaluatedAt = time.Now().UTC()

	if pol.Spec.Mode == resiliencev1alpha1.PolicyModeExternalEndpoint {
		snap = m.probeExternalOnly(probeCtx, pol)
	} else {
		snap = m.probeKubernetesTargets(probeCtx, pol)
		if pol.Spec.ExternalTargets != nil && len(pol.Spec.ExternalTargets.Targets) > 0 {
			extSnap := m.probeExternalOnly(probeCtx, pol)
			snap.ExternalChecked = true
			snap.ExternalHealthy = extSnap.ExternalHealthy
			snap.ExternalReadyCount = extSnap.ExternalReadyCount
			snap.ExternalTotalCount = extSnap.ExternalTotalCount
			if !extSnap.ExternalHealthy {
				snap.SummaryMessage = fmt.Sprintf("%s; external VIP check failed (%s)", snap.SummaryMessage, extSnap.SummaryMessage)
			}
		}
	}

	key := policyKey(pol.Namespace, pol.Name)
	m.mu.Lock()
	prev, hadPrev := m.snapshots[key]
	changed := !hadPrev || snapshotDiffers(prev, snap)
	m.snapshots[key] = snap
	m.mu.Unlock()

	return snap, changed
}

func (m *Manager) probeExternalOnly(ctx context.Context, pol *resiliencev1alpha1.WorkloadHealthPolicy) PolicySnapshot {
	snap := PolicySnapshot{
		EvaluatedAt:     time.Now().UTC(),
		ExternalChecked: true,
	}
	if pol.Spec.ExternalTargets == nil || len(pol.Spec.ExternalTargets.Targets) == 0 {
		snap.SummaryMessage = "no externalTargets configured"
		return snap
	}

	targets := pol.Spec.ExternalTargets.Targets
	minHealthy := int32(1)
	if pol.Spec.ExternalTargets.MinHealthyTargets != nil && *pol.Spec.ExternalTargets.MinHealthyTargets > 0 {
		minHealthy = *pol.Spec.ExternalTargets.MinHealthyTargets
	}

	var readyCount int32
	var failedNames []string

	for _, t := range targets {
		tName := t.Name
		if tName == "" {
			tName = net.JoinHostPort(t.Host, strconv.Itoa(int(t.Port)))
		}
		rawOK, errMsg := m.checkExternalEndpoint(ctx, pol, t)
		streakKey := fmt.Sprintf("%s/%s|ext|%s", pol.Namespace, pol.Name, tName)
		healthy := m.recordStreak(streakKey, rawOK, pol.Spec.Probe.FailureThreshold, pol.Spec.Probe.SuccessThreshold)
		if healthy {
			readyCount++
		} else {
			if errMsg != "" {
				failedNames = append(failedNames, fmt.Sprintf("%s(%s)", tName, errMsg))
			} else {
				failedNames = append(failedNames, tName)
			}
		}
	}

	total := int32(len(targets))
	snap.ReadyTargets = readyCount
	snap.TotalTargets = total
	snap.ExternalReadyCount = readyCount
	snap.ExternalTotalCount = total
	snap.ExternalHealthy = readyCount >= minHealthy

	if snap.ExternalHealthy {
		snap.SummaryMessage = fmt.Sprintf("external endpoints healthy (%d/%d reachable, min=%d)", readyCount, total, minHealthy)
	} else {
		snap.SummaryMessage = fmt.Sprintf("external endpoints unhealthy (%d/%d reachable, min=%d): failed [%s]", readyCount, total, minHealthy, strings.Join(failedNames, ", "))
	}
	return snap
}

func (m *Manager) checkExternalEndpoint(ctx context.Context, pol *resiliencev1alpha1.WorkloadHealthPolicy, t resiliencev1alpha1.ExternalTarget) (bool, string) {
	timeout := time.Duration(pol.Spec.Probe.TimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 5 * time.Second
	}

	// Use HTTP probe if protocol is HTTP or target specifies an explicit Path/Scheme.
	if pol.Spec.Probe.Protocol == resiliencev1alpha1.ProbeProtocolHTTP || t.Path != "" || t.Scheme != "" {
		schemeStr := t.Scheme
		pathStr := t.Path
		expectedStatus := int32(0)
		insecureTLS := true
		var headers map[string]string
		if pol.Spec.Probe.HTTP != nil {
			if schemeStr == "" {
				schemeStr = pol.Spec.Probe.HTTP.Scheme
			}
			if pathStr == "" {
				pathStr = pol.Spec.Probe.HTTP.Path
			}
			expectedStatus = pol.Spec.Probe.HTTP.ExpectedStatus
			insecureTLS = pol.Spec.Probe.HTTP.InsecureSkipVerify
			headers = pol.Spec.Probe.HTTP.Headers
		}
		if schemeStr == "" {
			if t.Port == 443 || t.Port == 8443 || t.Port == 9443 {
				schemeStr = "https"
			} else {
				schemeStr = "http"
			}
		}
		if pathStr == "" {
			pathStr = "/"
		}
		if !strings.HasPrefix(pathStr, "/") {
			pathStr = "/" + pathStr
		}
		url := fmt.Sprintf("%s://%s%s", schemeStr, net.JoinHostPort(t.Host, strconv.Itoa(int(t.Port))), pathStr)
		return doHTTPCheck(ctx, url, expectedStatus, headers, insecureTLS, timeout)
	}

	addr := net.JoinHostPort(t.Host, strconv.Itoa(int(t.Port)))
	dialer := net.Dialer{Timeout: timeout}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return false, err.Error()
	}
	_ = conn.Close()
	return true, ""
}

func (m *Manager) probeKubernetesTargets(ctx context.Context, pol *resiliencev1alpha1.WorkloadHealthPolicy) PolicySnapshot {
	snap := PolicySnapshot{
		EvaluatedAt: time.Now().UTC(),
	}
	pods, expectedTotal, err := m.resolveTargetPods(ctx, pol)
	if err != nil {
		snap.SummaryMessage = fmt.Sprintf("resolve target pods error: %v", err)
		return snap
	}

	sort.Slice(pods, func(i, j int) bool {
		return pods[i].Name < pods[j].Name
	})

	total := int32(len(pods))
	if expectedTotal > total {
		total = expectedTotal
	}
	snap.TotalTargets = total

	if len(pods) == 0 {
		snap.NoActiveDetected = pol.Spec.Mode == resiliencev1alpha1.PolicyModeActiveStandby
		snap.SummaryMessage = "no pods found matching targetRef"
		return snap
	}

	var readyCount int32
	var activePods []corev1.Pod
	var unhealthyPods []corev1.Pod
	var results []PodHealthResult

	for i := range pods {
		pod := pods[i]
		rawOK, reason := m.checkSinglePod(ctx, pol, &pod)
		streakKey := fmt.Sprintf("%s/%s|pod|%s", pol.Namespace, pol.Name, pod.Name)
		healthy := m.recordStreak(streakKey, rawOK, pol.Spec.Probe.FailureThreshold, pol.Spec.Probe.SuccessThreshold)

		isActive := false
		if pol.Spec.Mode == resiliencev1alpha1.PolicyModeActiveStandby {
			isActive = m.detectPodActiveRole(ctx, pol, &pod, healthy)
			if isActive {
				activePods = append(activePods, pod)
			}
		}

		if healthy {
			readyCount++
		} else {
			unhealthyPods = append(unhealthyPods, pod)
		}

		results = append(results, PodHealthResult{
			Pod:      pod,
			Healthy:  healthy,
			IsActive: isActive,
			NodeName: pod.Spec.NodeName,
			Reason:   reason,
		})
	}

	snap.ReadyTargets = readyCount
	snap.PodResults = results
	snap.UnhealthyPods = unhealthyPods
	snap.ActivePods = activePods

	if pol.Spec.Mode == resiliencev1alpha1.PolicyModeActiveStandby {
		switch len(activePods) {
		case 0:
			snap.NoActiveDetected = true
			snap.SummaryMessage = fmt.Sprintf("no Active pod detected across %d pod(s)", len(pods))
		case 1:
			snap.ActivePod = activePods[0].Name
			snap.ActiveNode = activePods[0].Spec.NodeName
			snap.SummaryMessage = fmt.Sprintf("active=%s (node=%s), healthy pods=%d/%d", snap.ActivePod, snap.ActiveNode, readyCount, total)
		default:
			snap.SplitBrain = true
			var names []string
			for _, ap := range activePods {
				names = append(names, fmt.Sprintf("%s@%s", ap.Name, ap.Spec.NodeName))
			}
			snap.SummaryMessage = fmt.Sprintf("SPLIT-BRAIN detected: %d pods reporting Active [%s]", len(activePods), strings.Join(names, ", "))
		}
	} else {
		snap.SummaryMessage = fmt.Sprintf("%d/%d targets healthy", readyCount, total)
	}

	return snap
}

func (m *Manager) checkSinglePod(ctx context.Context, pol *resiliencev1alpha1.WorkloadHealthPolicy, pod *corev1.Pod) (bool, string) {
	if pod.DeletionTimestamp != nil {
		return false, "pod is terminating"
	}
	if pod.Status.Phase != corev1.PodRunning {
		return false, fmt.Sprintf("pod phase is %s", pod.Status.Phase)
	}

	timeout := time.Duration(pol.Spec.Probe.TimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 5 * time.Second
	}

	switch pol.Spec.Probe.Protocol {
	case resiliencev1alpha1.ProbeProtocolPodReady, "":
		// In ActiveStandby mode where readinessProbe deliberately excludes Standby pods from Service endpoints,
		// a Running pod whose containers are all alive without CrashLoopBackOff is healthy as a Standby candidate;
		// ActiveDetection (PodReady, VIPBinding, Exec, HTTP) separately identifies which pod is Active.
		if pol.Spec.Mode == resiliencev1alpha1.PolicyModeActiveStandby &&
			pol.Spec.Probe.ActiveDetection != nil {
			return areContainersAlive(pod)
		}
		if isPodReadyCondition(pod) {
			return true, "PodReady=True"
		}
		return false, "PodReady=False"

	case resiliencev1alpha1.ProbeProtocolTCP:
		if pol.Spec.Probe.TCP == nil || pod.Status.PodIP == "" {
			return false, "missing TCP probe spec or podIP"
		}
		addr := net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(int(pol.Spec.Probe.TCP.Port)))
		dialer := net.Dialer{Timeout: timeout}
		conn, err := dialer.DialContext(ctx, "tcp", addr)
		if err != nil {
			return false, err.Error()
		}
		_ = conn.Close()
		return true, "tcp ok"

	case resiliencev1alpha1.ProbeProtocolHTTP:
		if pol.Spec.Probe.HTTP == nil || pod.Status.PodIP == "" {
			return false, "missing HTTP probe spec or podIP"
		}
		h := pol.Spec.Probe.HTTP
		schemeStr := h.Scheme
		if schemeStr == "" {
			schemeStr = "http"
		}
		pathStr := h.Path
		if pathStr == "" {
			pathStr = "/"
		}
		if !strings.HasPrefix(pathStr, "/") {
			pathStr = "/" + pathStr
		}
		url := fmt.Sprintf("%s://%s%s", schemeStr, net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(int(h.Port))), pathStr)
		return doHTTPCheck(ctx, url, h.ExpectedStatus, h.Headers, h.InsecureSkipVerify, timeout)

	case resiliencev1alpha1.ProbeProtocolExec:
		if pol.Spec.Probe.Exec == nil || len(pol.Spec.Probe.Exec.Command) == 0 {
			return false, "missing Exec probe command"
		}
		if m.executor == nil {
			return isPodReadyCondition(pod), "fallback to PodReady (no executor)"
		}
		cName := pol.Spec.Probe.Exec.ContainerName
		if cName == "" && len(pod.Spec.Containers) > 0 {
			cName = pod.Spec.Containers[0].Name
		}
		stdout, stderr, err := m.executor.ExecInPod(ctx, pod.Namespace, pod.Name, cName, pol.Spec.Probe.Exec.Command)
		if err != nil {
			return false, fmt.Sprintf("exec error: %v (%s)", err, strings.TrimSpace(stderr))
		}
		if exp := pol.Spec.Probe.Exec.ExpectedStdout; exp != "" && !strings.Contains(stdout, exp) {
			return false, fmt.Sprintf("stdout %q did not match %q", strings.TrimSpace(stdout), exp)
		}
		return true, "exec ok"

	case resiliencev1alpha1.ProbeProtocolWebhook:
		if pol.Spec.Probe.Webhook == nil {
			return false, "missing Webhook probe spec"
		}
		return doHTTPCheck(ctx, pol.Spec.Probe.Webhook.URL, 0, nil, pol.Spec.Probe.Webhook.InsecureSkipVerify, timeout)

	default:
		return isPodReadyCondition(pod), ""
	}
}

func (m *Manager) detectPodActiveRole(ctx context.Context, pol *resiliencev1alpha1.WorkloadHealthPolicy, pod *corev1.Pod, podHealthy bool) bool {
	if pod.Status.Phase != corev1.PodRunning || pod.DeletionTimestamp != nil {
		return false
	}
	ad := pol.Spec.Probe.ActiveDetection
	if ad == nil {
		return isPodReadyCondition(pod)
	}

	switch ad.Method {
	case resiliencev1alpha1.ActiveDetectionPodReady:
		return isPodReadyCondition(pod)

	case resiliencev1alpha1.ActiveDetectionVIPBinding:
		if ad.VIPAddress == "" || m.executor == nil {
			return false
		}
		cName := ad.ContainerName
		if cName == "" && len(pod.Spec.Containers) > 0 {
			cName = pod.Spec.Containers[0].Name
		}
		if len(ad.Command) > 0 {
			stdout, _, err := m.executor.ExecInPod(ctx, pod.Namespace, pod.Name, cName, ad.Command)
			if err != nil {
				return false
			}
			return strings.Contains(stdout, ad.VIPAddress)
		}
		// Try standard and sbin paths in case container $PATH omits /usr/sbin or /sbin.
		fallbackCmds := [][]string{
			{"ip", "-o", "addr", "show"},
			{"/usr/sbin/ip", "-o", "addr", "show"},
			{"/sbin/ip", "-o", "addr", "show"},
			{"/usr/sbin/ifconfig", "-a"},
			{"/sbin/ifconfig", "-a"},
		}
		for _, candidate := range fallbackCmds {
			stdout, _, err := m.executor.ExecInPod(ctx, pod.Namespace, pod.Name, cName, candidate)
			if err == nil {
				return strings.Contains(stdout, ad.VIPAddress)
			}
		}
		return false

	case resiliencev1alpha1.ActiveDetectionExec:
		if len(ad.Command) == 0 || m.executor == nil {
			return false
		}
		cName := ad.ContainerName
		if cName == "" && len(pod.Spec.Containers) > 0 {
			cName = pod.Spec.Containers[0].Name
		}
		stdout, _, err := m.executor.ExecInPod(ctx, pod.Namespace, pod.Name, cName, ad.Command)
		if err != nil {
			return false
		}
		if ad.MatchPattern == "" {
			return true
		}
		return strings.Contains(strings.TrimSpace(stdout), ad.MatchPattern)

	case resiliencev1alpha1.ActiveDetectionHTTP:
		if pod.Status.PodIP == "" || ad.HTTPPort <= 0 {
			return false
		}
		schemeStr := ad.HTTPScheme
		if schemeStr == "" {
			schemeStr = "http"
		}
		pathStr := ad.HTTPPath
		if pathStr == "" {
			pathStr = "/"
		}
		if !strings.HasPrefix(pathStr, "/") {
			pathStr = "/" + pathStr
		}
		url := fmt.Sprintf("%s://%s%s", schemeStr, net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(int(ad.HTTPPort))), pathStr)
		timeout := time.Duration(pol.Spec.Probe.TimeoutSeconds) * time.Second
		if timeout <= 0 {
			timeout = 5 * time.Second
		}
		body, status, err := fetchHTTPBody(ctx, url, ad.InsecureSkipVerify, timeout)
		if err != nil || status < 200 || status >= 300 {
			return false
		}
		if ad.MatchPattern == "" {
			return podHealthy
		}
		return strings.Contains(body, ad.MatchPattern)

	default:
		return isPodReadyCondition(pod)
	}
}

func (m *Manager) resolveTargetPods(ctx context.Context, pol *resiliencev1alpha1.WorkloadHealthPolicy) ([]corev1.Pod, int32, error) {
	if pol.Spec.TargetRef == nil {
		return nil, 0, fmt.Errorf("targetRef is nil for mode %s", pol.Spec.Mode)
	}
	ref := pol.Spec.TargetRef
	ns := ref.Namespace
	if ns == "" {
		ns = pol.Namespace
	}

	// If explicit LabelSelector is provided on TargetRef, select matching pods directly and compute desired replicas if workload objects match.
	if ref.Name == "" && ref.LabelSelector != nil {
		sel, err := metav1.LabelSelectorAsSelector(ref.LabelSelector)
		if err != nil {
			return nil, 0, err
		}
		var podList corev1.PodList
		if err := m.client.List(ctx, &podList, client.InNamespace(ns), client.MatchingLabelsSelector{Selector: sel}); err != nil {
			return nil, 0, err
		}
		expected := m.expectedReplicasBySelector(ctx, ns, ref.Kind, sel)
		return podList.Items, expected, nil
	}

	switch ref.Kind {
	case "Deployment":
		var deploy appsv1.Deployment
		if err := m.client.Get(ctx, types.NamespacedName{Namespace: ns, Name: ref.Name}, &deploy); err != nil {
			return nil, 0, err
		}
		sel, err := metav1.LabelSelectorAsSelector(deploy.Spec.Selector)
		if err != nil {
			return nil, 0, err
		}
		var podList corev1.PodList
		if err := m.client.List(ctx, &podList, client.InNamespace(ns), client.MatchingLabelsSelector{Selector: sel}); err != nil {
			return nil, 0, err
		}
		replicas := int32(1)
		if deploy.Spec.Replicas != nil {
			replicas = *deploy.Spec.Replicas
		}
		return podList.Items, replicas, nil

	case "StatefulSet":
		var sts appsv1.StatefulSet
		if err := m.client.Get(ctx, types.NamespacedName{Namespace: ns, Name: ref.Name}, &sts); err != nil {
			return nil, 0, err
		}
		sel, err := metav1.LabelSelectorAsSelector(sts.Spec.Selector)
		if err != nil {
			return nil, 0, err
		}
		var podList corev1.PodList
		if err := m.client.List(ctx, &podList, client.InNamespace(ns), client.MatchingLabelsSelector{Selector: sel}); err != nil {
			return nil, 0, err
		}
		replicas := int32(1)
		if sts.Spec.Replicas != nil {
			replicas = *sts.Spec.Replicas
		}
		return podList.Items, replicas, nil

	case "DaemonSet":
		var ds appsv1.DaemonSet
		if err := m.client.Get(ctx, types.NamespacedName{Namespace: ns, Name: ref.Name}, &ds); err != nil {
			return nil, 0, err
		}
		sel, err := metav1.LabelSelectorAsSelector(ds.Spec.Selector)
		if err != nil {
			return nil, 0, err
		}
		var podList corev1.PodList
		if err := m.client.List(ctx, &podList, client.InNamespace(ns), client.MatchingLabelsSelector{Selector: sel}); err != nil {
			return nil, 0, err
		}
		return podList.Items, ds.Status.DesiredNumberScheduled, nil

	case "Pod":
		if ref.Name != "" {
			var pod corev1.Pod
			if err := m.client.Get(ctx, types.NamespacedName{Namespace: ns, Name: ref.Name}, &pod); err != nil {
				return nil, 1, err
			}
			return []corev1.Pod{pod}, 1, nil
		}
		var podList corev1.PodList
		if err := m.client.List(ctx, &podList, client.InNamespace(ns)); err != nil {
			return nil, 0, err
		}
		return podList.Items, int32(len(podList.Items)), nil

	default:
		return nil, 0, fmt.Errorf("unsupported targetRef.kind: %s", ref.Kind)
	}
}

func (m *Manager) expectedReplicasBySelector(ctx context.Context, ns, kind string, sel labels.Selector) int32 {
	var total int32
	if kind == "Deployment" || kind == "Pod" || kind == "" {
		var list appsv1.DeploymentList
		if err := m.client.List(ctx, &list, client.InNamespace(ns), client.MatchingLabelsSelector{Selector: sel}); err == nil {
			for _, d := range list.Items {
				if d.Spec.Replicas != nil {
					total += *d.Spec.Replicas
				} else {
					total++
				}
			}
		}
	}
	if kind == "StatefulSet" || kind == "Pod" || kind == "" {
		var list appsv1.StatefulSetList
		if err := m.client.List(ctx, &list, client.InNamespace(ns), client.MatchingLabelsSelector{Selector: sel}); err == nil {
			for _, s := range list.Items {
				if s.Spec.Replicas != nil {
					total += *s.Spec.Replicas
				} else {
					total++
				}
			}
		}
	}
	if kind == "DaemonSet" || kind == "Pod" || kind == "" {
		var list appsv1.DaemonSetList
		if err := m.client.List(ctx, &list, client.InNamespace(ns), client.MatchingLabelsSelector{Selector: sel}); err == nil {
			for _, ds := range list.Items {
				total += ds.Status.DesiredNumberScheduled
			}
		}
	}
	return total
}

func (m *Manager) recordStreak(key string, rawOK bool, failureThreshold, successThreshold int32) bool {
	if failureThreshold <= 0 {
		failureThreshold = 3
	}
	if successThreshold <= 0 {
		successThreshold = 1
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	st, exists := m.streaks[key]
	if !exists {
		st = &targetStreak{}
		m.streaks[key] = st
	}

	if rawOK {
		st.failStreak = 0
		st.successStreak++
		if !st.initialized {
			st.initialized = true
			st.healthy = st.successStreak >= successThreshold
		} else if !st.healthy && st.successStreak >= successThreshold {
			st.healthy = true
		}
	} else {
		st.successStreak = 0
		st.failStreak++
		if !st.initialized {
			// A target that is already down on initial inspection is immediately treated as unhealthy
			// so upstream dependency suppression acts without a false-healthy delay window.
			st.initialized = true
			st.healthy = false
		} else if st.healthy && st.failStreak >= failureThreshold {
			st.healthy = false
		}
	}
	return st.healthy
}

func isPodReadyCondition(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func areContainersAlive(pod *corev1.Pod) (bool, string) {
	if len(pod.Status.ContainerStatuses) == 0 {
		return pod.Status.Phase == corev1.PodRunning, "running (no containerStatuses yet)"
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Waiting != nil && (cs.State.Waiting.Reason == "CrashLoopBackOff" || cs.State.Waiting.Reason == "ErrImagePull" || cs.State.Waiting.Reason == "ImagePullBackOff") {
			return false, fmt.Sprintf("container %s waiting: %s", cs.Name, cs.State.Waiting.Reason)
		}
		if cs.State.Terminated != nil {
			return false, fmt.Sprintf("container %s terminated", cs.Name)
		}
		if cs.State.Running == nil {
			return false, fmt.Sprintf("container %s not running", cs.Name)
		}
	}
	return true, "containers running"
}

func doHTTPCheck(ctx context.Context, url string, expectedStatus int32, headers map[string]string, insecureTLS bool, timeout time.Duration) (bool, string) {
	hc := &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: insecureTLS}, //nolint:gosec
		},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false, err.Error()
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := hc.Do(req)
	if err != nil {
		return false, err.Error()
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	if expectedStatus > 0 {
		if int32(resp.StatusCode) != expectedStatus {
			return false, fmt.Sprintf("unexpected HTTP status %d (want %d)", resp.StatusCode, expectedStatus)
		}
		return true, ""
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 400 {
		return true, ""
	}
	return false, fmt.Sprintf("HTTP status %d", resp.StatusCode)
}

func fetchHTTPBody(ctx context.Context, url string, insecureTLS bool, timeout time.Duration) (string, int, error) {
	hc := &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: insecureTLS}, //nolint:gosec
		},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", 0, err
	}
	resp, err := hc.Do(req)
	if err != nil {
		return "", 0, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	return string(b), resp.StatusCode, err
}

func snapshotDiffers(a, b PolicySnapshot) bool {
	return a.ReadyTargets != b.ReadyTargets ||
		a.TotalTargets != b.TotalTargets ||
		a.ActivePod != b.ActivePod ||
		a.ActiveNode != b.ActiveNode ||
		a.SplitBrain != b.SplitBrain ||
		a.NoActiveDetected != b.NoActiveDetected ||
		a.ExternalChecked != b.ExternalChecked ||
		a.ExternalHealthy != b.ExternalHealthy
}

func policyKey(namespace, name string) string {
	return fmt.Sprintf("%s/%s", namespace, name)
}
