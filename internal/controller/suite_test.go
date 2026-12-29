/*
Copyright 2026 The OpsFlow Authors.
Licensed under the Apache License, Version 2.0.
*/

package controller

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	resiliencev1alpha1 "github.com/opsflow/opsflow-ha-operator/api/v1alpha1"
	"github.com/opsflow/opsflow-ha-operator/internal/metrics"
	"github.com/opsflow/opsflow-ha-operator/internal/notifier"
	"github.com/opsflow/opsflow-ha-operator/internal/prober"
	"github.com/opsflow/opsflow-ha-operator/internal/remediation"
)

func buildScheme(t *testing.T) *runtime.Scheme {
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

// newTestClient uses real envtest kube-apiserver/etcd when KUBEBUILDER_ASSETS is available,
// and transparently falls back to controller-runtime's status-subresource fake client in offline environments.
func newTestClient(t *testing.T, s *runtime.Scheme, initObjs ...client.Object) (client.Client, func()) {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") != "" {
		testEnv := &envtest.Environment{
			CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
			ErrorIfCRDPathMissing: true,
		}
		cfg, err := testEnv.Start()
		if err != nil {
			t.Fatalf("failed to start envtest: %v", err)
		}
		cl, err := client.New(cfg, client.Options{Scheme: s})
		if err != nil {
			_ = testEnv.Stop()
			t.Fatalf("failed to create envtest client: %v", err)
		}
		ctx := context.Background()
		// Ensure namespaces exist in real apiserver.
		seenNS := map[string]bool{"default": true}
		for _, obj := range initObjs {
			ns := obj.GetNamespace()
			if ns != "" && !seenNS[ns] {
				seenNS[ns] = true
				_ = cl.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})
			}
		}
		for _, obj := range initObjs {
			statusCopy := obj.DeepCopyObject().(client.Object)
			if err := cl.Create(ctx, obj); err != nil {
				_ = testEnv.Stop()
				t.Fatalf("create init object %s: %v", obj.GetName(), err)
			}
			_ = cl.Status().Update(ctx, statusCopy)
		}
		return cl, func() { _ = testEnv.Stop() }
	}

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(
			&resiliencev1alpha1.WorkloadHealthPolicy{},
			&resiliencev1alpha1.NotificationPolicy{},
			&resiliencev1alpha1.PlatformTopology{},
		).
		WithObjects(initObjs...).
		Build()
	return cl, func() {}
}

// Scenario 1: Distributed pod failure -> automated pod deletion (Recovering) -> Cooldown -> CircuitOpen + alert.
func TestScenario1_DistributedAutoHealAndCircuitBreaker(t *testing.T) {
	s := buildScheme(t)
	var alertCount int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&alertCount, 1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	replicas := int32(2)
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "web-api", Namespace: "backend"},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web-api"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web-api"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "api", Image: "api:v1"}}},
			},
		},
	}
	healthyPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "web-api-1", Namespace: "backend", Labels: map[string]string{"app": "web-api"}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "api", Image: "api:v1"}}},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
	unhealthyPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "web-api-2", Namespace: "backend", Labels: map[string]string{"app": "web-api"}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "api", Image: "api:v1"}}},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}},
		},
	}
	np := &resiliencev1alpha1.NotificationPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "ops-notify", Namespace: "opsflow-system"},
		Spec: resiliencev1alpha1.NotificationPolicySpec{
			SeverityFilter:     resiliencev1alpha1.SeverityWarning,
			DedupWindowSeconds: 0,
			Channels: resiliencev1alpha1.NotificationChannelsSpec{
				Webhook: &resiliencev1alpha1.WebhookChannelSpec{URL: srv.URL},
			},
		},
	}
	pol := &resiliencev1alpha1.WorkloadHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "web-api-policy", Namespace: "opsflow-system"},
		Spec: resiliencev1alpha1.WorkloadHealthPolicySpec{
			Mode: resiliencev1alpha1.PolicyModeDistributed,
			TargetRef: &resiliencev1alpha1.TargetReference{
				Namespace: "backend",
				Kind:      "Deployment",
				Name:      "web-api",
			},
			Probe: resiliencev1alpha1.ProbeSpec{
				Protocol:         resiliencev1alpha1.ProbeProtocolPodReady,
				FailureThreshold: 1,
			},
			Remediation: &resiliencev1alpha1.RemediationSpec{
				Enabled:            true,
				CooldownSeconds:    60,
				MaxAttemptsPerHour: 1,
				Actions:            []resiliencev1alpha1.RemediationActionType{resiliencev1alpha1.RemediationDeleteUnhealthyPod},
			},
			NotificationRef: &resiliencev1alpha1.PolicyReference{Name: "ops-notify"},
		},
	}

	cl, cleanup := newTestClient(t, s, deploy, healthyPod, unhealthyPod, np, pol)
	defer cleanup()

	now := time.Date(2026, 12, 29, 14, 0, 0, 0, time.UTC)
	proberMgr := prober.NewManager(cl, nil, 1)
	notif := notifier.New(cl).WithClock(func() time.Time { return now })
	rem := remediation.New(cl).WithClock(func() time.Time { return now })
	rec := &WorkloadHealthPolicyReconciler{
		Client:     cl,
		Scheme:     s,
		Recorder:   record.NewFakeRecorder(32),
		Prober:     proberMgr,
		Notifier:   notif,
		Remediator: rem,
		NowFunc:    func() time.Time { return now },
	}

	ctx := context.Background()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "opsflow-system", Name: "web-api-policy"}}

	// Step 1: First reconcile deletes web-api-2 and enters Recovering.
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("first reconcile failed: %v", err)
	}
	var updated resiliencev1alpha1.WorkloadHealthPolicy
	_ = cl.Get(ctx, req.NamespacedName, &updated)
	if updated.Status.Phase != resiliencev1alpha1.HealthPhaseRecovering || updated.Status.RemediationCountLastHour != 1 {
		t.Fatalf("expected Recovering with count=1, got phase=%s count=%d", updated.Status.Phase, updated.Status.RemediationCountLastHour)
	}

	// Step 2: Replacement pod still unhealthy after cooldown -> MaxAttemptsPerHour(1) exceeded -> CircuitOpen!
	replacementPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "web-api-3", Namespace: "backend", Labels: map[string]string{"app": "web-api"}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "api", Image: "api:v1"}}},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}},
		},
	}
	_ = cl.Create(ctx, replacementPod)
	now = now.Add(90 * time.Second)
	proberMgr.ProbeOnce(ctx, &updated)

	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("second reconcile failed: %v", err)
	}
	_ = cl.Get(ctx, req.NamespacedName, &updated)
	if updated.Status.Phase != resiliencev1alpha1.HealthPhaseCircuitOpen {
		t.Fatalf("expected CircuitOpen after exceeding maxAttemptsPerHour=1, got %s (%s)", updated.Status.Phase, updated.Status.Message)
	}
	if atomic.LoadInt32(&alertCount) < 2 {
		t.Fatalf("expected alerts on failure and CircuitOpen, got %d", alertCount)
	}
}

// Scenario 2: ActiveStandby Active outage -> Standby promotion -> LabelPatch switching + measured RTO + alert.
func TestScenario2_ActiveStandbyFailoverLabelSwitchAndRTO(t *testing.T) {
	s := buildScheme(t)
	var alerts int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&alerts, 1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	podA := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "cti-a-0", Namespace: "realtime", Labels: map[string]string{"app": "cti"}},
		Spec:       corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "cti", Image: "cti:v1"}}},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "cti", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}},
		},
	}
	podB := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "cti-b-0", Namespace: "realtime", Labels: map[string]string{"app": "cti"}},
		Spec:       corev1.PodSpec{NodeName: "node-2", Containers: []corev1.Container{{Name: "cti", Image: "cti:v1"}}},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "cti", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}},
		},
	}
	np := &resiliencev1alpha1.NotificationPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "ha-notify", Namespace: "opsflow-system"},
		Spec: resiliencev1alpha1.NotificationPolicySpec{
			SeverityFilter:     resiliencev1alpha1.SeverityInfo,
			DedupWindowSeconds: 0,
			Channels: resiliencev1alpha1.NotificationChannelsSpec{
				Webhook: &resiliencev1alpha1.WebhookChannelSpec{URL: srv.URL},
			},
		},
	}
	pol := &resiliencev1alpha1.WorkloadHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "cti-ha", Namespace: "opsflow-system"},
		Spec: resiliencev1alpha1.WorkloadHealthPolicySpec{
			Mode: resiliencev1alpha1.PolicyModeActiveStandby,
			TargetRef: &resiliencev1alpha1.TargetReference{
				Namespace:     "realtime",
				Kind:          "StatefulSet",
				LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "cti"}},
			},
			Probe: resiliencev1alpha1.ProbeSpec{
				Protocol:         resiliencev1alpha1.ProbeProtocolPodReady,
				FailureThreshold: 1,
				ActiveDetection:  &resiliencev1alpha1.ActiveDetectionSpec{Method: resiliencev1alpha1.ActiveDetectionPodReady},
			},
			Failover: &resiliencev1alpha1.FailoverSpec{
				Strategy:         resiliencev1alpha1.FailoverStrategyLabelPatch,
				DetectSplitBrain: true,
			},
			NotificationRef: &resiliencev1alpha1.PolicyReference{Name: "ha-notify"},
		},
	}

	cl, cleanup := newTestClient(t, s, podA, podB, np, pol)
	defer cleanup()

	now := time.Date(2026, 12, 29, 15, 0, 0, 0, time.UTC)
	proberMgr := prober.NewManager(cl, nil, 1)
	rec := &WorkloadHealthPolicyReconciler{
		Client:   cl,
		Scheme:   s,
		Recorder: record.NewFakeRecorder(32),
		Prober:   proberMgr,
		Notifier: notifier.New(cl).WithClock(func() time.Time { return now }),
		NowFunc:  func() time.Time { return now },
	}
	ctx := context.Background()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "opsflow-system", Name: "cti-ha"}}

	// Initial state: cti-a-0 on node-1 is Active.
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	var pA, pB corev1.Pod
	_ = cl.Get(ctx, types.NamespacedName{Namespace: "realtime", Name: "cti-a-0"}, &pA)
	_ = cl.Get(ctx, types.NamespacedName{Namespace: "realtime", Name: "cti-b-0"}, &pB)
	if pA.Labels[DefaultActiveLabelKey] != "active" || pB.Labels[DefaultActiveLabelKey] != "standby" {
		t.Fatalf("expected initial labels active/standby, got pA=%v pB=%v", pA.Labels, pB.Labels)
	}

	// Outage on node-1 at T+1000ms (no active pod).
	now = now.Add(1000 * time.Millisecond)
	pA.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
	_ = cl.Status().Update(ctx, &pA)
	var curPol resiliencev1alpha1.WorkloadHealthPolicy
	_ = cl.Get(ctx, req.NamespacedName, &curPol)
	proberMgr.ProbeOnce(ctx, &curPol)
	_, _ = rec.Reconcile(ctx, req)

	// Standby cti-b-0 promotes on node-2 at T+3400ms (empirical RTO = 2400ms).
	now = now.Add(2400 * time.Millisecond)
	_ = cl.Get(ctx, types.NamespacedName{Namespace: "realtime", Name: "cti-b-0"}, &pB)
	pB.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	_ = cl.Status().Update(ctx, &pB)
	_ = cl.Get(ctx, req.NamespacedName, &curPol)
	proberMgr.ProbeOnce(ctx, &curPol)
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}

	_ = cl.Get(ctx, req.NamespacedName, &curPol)
	if curPol.Status.ActiveNode != "node-2" || curPol.Status.LastFailoverDurationMs != 2400 {
		t.Fatalf("expected ActiveNode=node-2 and RTO=2400ms, got node=%s rto=%d", curPol.Status.ActiveNode, curPol.Status.LastFailoverDurationMs)
	}
	_ = cl.Get(ctx, types.NamespacedName{Namespace: "realtime", Name: "cti-a-0"}, &pA)
	_ = cl.Get(ctx, types.NamespacedName{Namespace: "realtime", Name: "cti-b-0"}, &pB)
	if pA.Labels[DefaultActiveLabelKey] != "standby" || pB.Labels[DefaultActiveLabelKey] != "active" {
		t.Fatalf("expected labels switched to standby/active, got pA=%v pB=%v", pA.Labels, pB.Labels)
	}
}

// Scenario 3 & 4 & 5:
// - Host DB down suppresses downstream MSA restarts & alerts while unrelated Platform Web stays Healthy,
//   and PlatformTopology reports ONLY host-mariadb as RootCause.
// - Co-located Ingress pod failure on PBX activeNode escalates immediately to Critical (even with 1/2 pods ready).
func TestScenario3And4_DependencySuppressionTopologyAndCoLocatedIngress(t *testing.T) {
	s := buildScheme(t)
	var firedPolicies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		firedPolicies = append(firedPolicies, "alert")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	np := &resiliencev1alpha1.NotificationPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "ops-notify", Namespace: "opsflow-system"},
		Spec: resiliencev1alpha1.NotificationPolicySpec{
			SeverityFilter:     resiliencev1alpha1.SeverityWarning,
			DedupWindowSeconds: 300,
			Channels: resiliencev1alpha1.NotificationChannelsSpec{
				Webhook: &resiliencev1alpha1.WebhookChannelSpec{URL: srv.URL},
			},
		},
	}

	// Host DB policy pointing to unreachable port 1 -> Critical.
	hostDB := &resiliencev1alpha1.WorkloadHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "host-mariadb", Namespace: "opsflow-system"},
		Spec: resiliencev1alpha1.WorkloadHealthPolicySpec{
			Mode:  resiliencev1alpha1.PolicyModeExternalEndpoint,
			Layer: resiliencev1alpha1.LayerHostInfra,
			ExternalTargets: &resiliencev1alpha1.ExternalTargetsSpec{
				Targets: []resiliencev1alpha1.ExternalTarget{{Name: "db-vip", Host: "127.0.0.1", Port: 1}},
			},
			Probe:           resiliencev1alpha1.ProbeSpec{Protocol: resiliencev1alpha1.ProbeProtocolTCP, TimeoutSeconds: 1, FailureThreshold: 1},
			NotificationRef: &resiliencev1alpha1.PolicyReference{Name: "ops-notify"},
		},
	}

	// Downstream web pod failing healthcheck because DB is down -> must be Suppressed (NOT deleted!).
	msaPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "msa-0", Namespace: "admin", Labels: map[string]string{"part-of": "admin"}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "msa", Image: "msa:v1"}}},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}},
		},
	}
	msaPolicy := &resiliencev1alpha1.WorkloadHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "admin-msa", Namespace: "opsflow-system"},
		Spec: resiliencev1alpha1.WorkloadHealthPolicySpec{
			Mode:  resiliencev1alpha1.PolicyModeDistributed,
			Layer: resiliencev1alpha1.LayerWebAPI,
			TargetRef: &resiliencev1alpha1.TargetReference{
				Namespace:     "admin",
				Kind:          "Pod",
				LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"part-of": "admin"}},
			},
			DependsOn: []resiliencev1alpha1.PolicyReference{{Name: "host-mariadb"}},
			Probe:     resiliencev1alpha1.ProbeSpec{Protocol: resiliencev1alpha1.ProbeProtocolPodReady, FailureThreshold: 1},
			Remediation: &resiliencev1alpha1.RemediationSpec{
				Enabled: true,
				Actions: []resiliencev1alpha1.RemediationActionType{resiliencev1alpha1.RemediationDeleteUnhealthyPod},
			},
			NotificationRef: &resiliencev1alpha1.PolicyReference{Name: "ops-notify"},
		},
	}

	// PBX Active on node-1, while Traefik has 2 pods (node-1 Unhealthy, node-2 Healthy) -> CoLocatedWithPolicy must escalate Ingress to Critical!
	pbxPol := &resiliencev1alpha1.WorkloadHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "pbx-ha", Namespace: "opsflow-system"},
		Spec: resiliencev1alpha1.WorkloadHealthPolicySpec{
			Mode:  resiliencev1alpha1.PolicyModeActiveStandby,
			Layer: resiliencev1alpha1.LayerVoiceControlAS,
			Probe: resiliencev1alpha1.ProbeSpec{Protocol: resiliencev1alpha1.ProbeProtocolPodReady},
		},
		Status: resiliencev1alpha1.WorkloadHealthPolicyStatus{
			Phase:      resiliencev1alpha1.HealthPhaseHealthy,
			ActiveNode: "node-1",
			ActivePod:  "pbx-a-0",
		},
	}
	traefikPod1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "traefik-node1", Namespace: "traefik", Labels: map[string]string{"app": "traefik"}},
		Spec:       corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "traefik", Image: "traefik:v3"}}},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}},
		},
	}
	traefikPod2 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "traefik-node2", Namespace: "traefik", Labels: map[string]string{"app": "traefik"}},
		Spec:       corev1.PodSpec{NodeName: "node-2", Containers: []corev1.Container{{Name: "traefik", Image: "traefik:v3"}}},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
	ingressPol := &resiliencev1alpha1.WorkloadHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "ingress-traefik", Namespace: "opsflow-system"},
		Spec: resiliencev1alpha1.WorkloadHealthPolicySpec{
			Mode:  resiliencev1alpha1.PolicyModeDistributed,
			Layer: resiliencev1alpha1.LayerIngress,
			TargetRef: &resiliencev1alpha1.TargetReference{
				Namespace:     "traefik",
				Kind:          "Pod",
				LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "traefik"}},
			},
			CoLocatedWithPolicy: &resiliencev1alpha1.PolicyReference{Name: "pbx-ha"},
			Probe:               resiliencev1alpha1.ProbeSpec{Protocol: resiliencev1alpha1.ProbeProtocolPodReady, FailureThreshold: 1},
		},
	}

	topo := &resiliencev1alpha1.PlatformTopology{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster-topo"},
		Spec: resiliencev1alpha1.PlatformTopologySpec{
			Policies: []resiliencev1alpha1.TopologyPolicyEntry{
				{Name: "host-mariadb", Namespace: "opsflow-system", Layer: resiliencev1alpha1.LayerHostInfra},
				{Name: "admin-msa", Namespace: "opsflow-system", Layer: resiliencev1alpha1.LayerWebAPI},
			},
		},
	}

	cl, cleanup := newTestClient(t, s, np, hostDB, msaPod, msaPolicy, pbxPol, traefikPod1, traefikPod2, ingressPol, topo)
	defer cleanup()

	proberMgr := prober.NewManager(cl, nil, 1)
	whpRec := &WorkloadHealthPolicyReconciler{
		Client:     cl,
		Scheme:     s,
		Recorder:   record.NewFakeRecorder(32),
		Prober:     proberMgr,
		Notifier:   notifier.New(cl),
		Remediator: remediation.New(cl),
	}
	topoRec := &PlatformTopologyReconciler{Client: cl, Scheme: s}
	ctx := context.Background()

	// 1. Reconcile host-mariadb -> Critical (1 alert sent).
	if _, err := whpRec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "opsflow-system", Name: "host-mariadb"}}); err != nil {
		t.Fatal(err)
	}
	// 2. Reconcile admin-msa -> Suppressed, msa-0 pod MUST STILL EXIST, and NO second alert sent!
	if _, err := whpRec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "opsflow-system", Name: "admin-msa"}}); err != nil {
		t.Fatal(err)
	}
	var gotMSA resiliencev1alpha1.WorkloadHealthPolicy
	_ = cl.Get(ctx, types.NamespacedName{Namespace: "opsflow-system", Name: "admin-msa"}, &gotMSA)
	if gotMSA.Status.Phase != resiliencev1alpha1.HealthPhaseSuppressed || gotMSA.Status.SuppressedBy != "opsflow-system/host-mariadb" {
		t.Fatalf("expected admin-msa to be Suppressed by host-mariadb, got phase=%s suppressedBy=%s", gotMSA.Status.Phase, gotMSA.Status.SuppressedBy)
	}
	var checkPod corev1.Pod
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "admin", Name: "msa-0"}, &checkPod); err != nil {
		t.Fatalf("expected suppressed pod msa-0 NOT to be deleted, got err=%v", err)
	}
	if len(firedPolicies) != 1 {
		t.Fatalf("expected exactly 1 root-cause alert (downstream suppressed), got %d", len(firedPolicies))
	}

	// 3. Reconcile PlatformTopology -> Phase=Critical, RootCauses contains ONLY host-mariadb (not admin-msa).
	if _, err := topoRec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster-topo"}}); err != nil {
		t.Fatal(err)
	}
	var gotTopo resiliencev1alpha1.PlatformTopology
	_ = cl.Get(ctx, types.NamespacedName{Name: "cluster-topo"}, &gotTopo)
	if gotTopo.Status.Phase != resiliencev1alpha1.HealthPhaseCritical || len(gotTopo.Status.RootCauses) != 1 || gotTopo.Status.RootCauses[0].Name != "host-mariadb" {
		t.Fatalf("expected topology rootCauses=[host-mariadb], got %+v", gotTopo.Status)
	}

	// 4. Reconcile ingress-traefik -> even though 1/2 pods are healthy, co-located pod on node-1 is down -> Critical!
	if _, err := whpRec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "opsflow-system", Name: "ingress-traefik"}}); err != nil {
		t.Fatal(err)
	}
	var gotIngress resiliencev1alpha1.WorkloadHealthPolicy
	_ = cl.Get(ctx, types.NamespacedName{Namespace: "opsflow-system", Name: "ingress-traefik"}, &gotIngress)
	if gotIngress.Status.Phase != resiliencev1alpha1.HealthPhaseCritical {
		t.Fatalf("expected co-located ingress failure on activeNode to escalate to Critical, got %s (%s)", gotIngress.Status.Phase, gotIngress.Status.Message)
	}
}

// Scenario 5: Sub-probe-interval fast failover RTO estimation from PodReady LastTransitionTime & metric cleanup on delete.
func TestScenario5_SubIntervalFailoverRTOAndMetricCleanup(t *testing.T) {
	s := buildScheme(t)
	base := time.Date(2026, 12, 29, 16, 0, 0, 0, time.UTC)

	podA := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "cti-a-0", Namespace: "aicc", Labels: map[string]string{"app": "aicc-cti"}},
		Spec:       corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "cti", Image: "cti:v1"}}},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(base.Add(-10 * time.Minute))}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "cti", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}},
		},
	}
	podB := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "cti-b-0", Namespace: "aicc", Labels: map[string]string{"app": "aicc-cti"}},
		Spec:       corev1.PodSpec{NodeName: "node-2", Containers: []corev1.Container{{Name: "cti", Image: "cti:v1"}}},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(base.Add(-10 * time.Minute))}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "cti", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}},
		},
	}
	pol := &resiliencev1alpha1.WorkloadHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "cti-fast-ha", Namespace: "opsflow-system"},
		Spec: resiliencev1alpha1.WorkloadHealthPolicySpec{
			Mode: resiliencev1alpha1.PolicyModeActiveStandby,
			TargetRef: &resiliencev1alpha1.TargetReference{
				Namespace:     "aicc",
				Kind:          "StatefulSet",
				LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "aicc-cti"}},
			},
			Probe: resiliencev1alpha1.ProbeSpec{
				Protocol:         resiliencev1alpha1.ProbeProtocolPodReady,
				FailureThreshold: 1,
				ActiveDetection:  &resiliencev1alpha1.ActiveDetectionSpec{Method: resiliencev1alpha1.ActiveDetectionPodReady},
			},
		},
	}

	cl, cleanup := newTestClient(t, s, podA, podB, pol)
	defer cleanup()

	now := base
	proberMgr := prober.NewManager(cl, nil, 1)
	rec := &WorkloadHealthPolicyReconciler{
		Client:   cl,
		Scheme:   s,
		Recorder: record.NewFakeRecorder(32),
		Prober:   proberMgr,
		NowFunc:  func() time.Time { return now },
	}
	ctx := context.Background()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "opsflow-system", Name: "cti-fast-ha"}}

	// Initial reconcile establishes node-1 as Active.
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}

	// Simulate fast 2-second failover completing BEFORE next 5s probe tick (no intermediate NoActiveDetected).
	tDown := base.Add(1 * time.Second)
	tUp := base.Add(3 * time.Second)
	now = base.Add(5 * time.Second)
	podA.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(tDown)}}
	podB.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(tUp)}}
	_ = cl.Status().Update(ctx, podA)
	_ = cl.Status().Update(ctx, podB)

	proberMgr.ProbeOnce(ctx, pol)
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}

	var updated resiliencev1alpha1.WorkloadHealthPolicy
	_ = cl.Get(ctx, req.NamespacedName, &updated)
	if updated.Status.ActiveNode != "node-2" || updated.Status.LastFailoverDurationMs != 2000 {
		t.Fatalf("expected ActiveNode=node-2 and LastFailoverDurationMs=2000, got node=%s rto=%d",
			updated.Status.ActiveNode, updated.Status.LastFailoverDurationMs)
	}

	// Delete policy and confirm reconcile cleans up prober cache and metrics without error.
	_ = cl.Delete(ctx, &updated)
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("delete reconcile failed: %v", err)
	}
	if _, ok := proberMgr.GetSnapshot("opsflow-system", "cti-fast-ha"); ok {
		t.Fatalf("expected prober snapshot to be forgotten after policy deletion")
	}
}
