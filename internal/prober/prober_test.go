/*
Copyright 2026 The OpsFlow Authors.
Licensed under the Apache License, Version 2.0.
*/

package prober

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	resiliencev1alpha1 "github.com/opsflow/opsflow-ha-operator/api/v1alpha1"
)

type mockExec struct {
	outputs    map[string]string
	failFirstIp bool
}

func (m *mockExec) ExecInPod(_ context.Context, _, podName, containerName string, cmd []string) (string, string, error) {
	if m.failFirstIp && len(cmd) > 0 && cmd[0] == "ip" {
		return "", "ip: not found in PATH", fmt.Errorf("executable file not found in $PATH")
	}
	key := fmt.Sprintf("%s/%s", podName, containerName)
	if out, ok := m.outputs[key]; ok {
		return out, "", nil
	}
	return "", "", nil
}

func TestProber_ExternalMinHealthyAndActiveStandbyVIP(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			_ = conn.Close()
		}
	}()

	_, portStr, _ := net.SplitHostPort(ln.Addr().String())
	openPort, _ := strconv.Atoi(portStr)

	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = resiliencev1alpha1.AddToScheme(s)

	podA := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "media-a-0",
			Namespace: "realtime",
			Labels:    map[string]string{"app": "media"},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-a",
			Containers: []corev1.Container{{Name: "media-engine"}, {Name: "admin-ui"}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
		},
	}
	podB := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "media-b-0",
			Namespace: "realtime",
			Labels:    map[string]string{"app": "media"},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-b",
			Containers: []corev1.Container{{Name: "media-engine"}, {Name: "admin-ui"}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(podA, podB).Build()
	execMock := &mockExec{
		outputs: map[string]string{
			"media-a-0/media-engine": "2: eth0    inet 192.0.2.11/24\n2: eth0    inet 192.0.2.18/24 scope global secondary",
			"media-b-0/media-engine": "2: eth0    inet 192.0.2.19/24",
		},
	}
	mgr := NewManager(cl, execMock, 2)

	// 1. ExternalEndpoint with 1 open port and 1 closed port should pass when minHealthyTargets=1.
	minOne := int32(1)
	extPol := &resiliencev1alpha1.WorkloadHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "host-nfs", Namespace: "opsflow-system"},
		Spec: resiliencev1alpha1.WorkloadHealthPolicySpec{
			Mode: resiliencev1alpha1.PolicyModeExternalEndpoint,
			ExternalTargets: &resiliencev1alpha1.ExternalTargetsSpec{
				MinHealthyTargets: &minOne,
				Targets: []resiliencev1alpha1.ExternalTarget{
					{Name: "active-vip", Host: "127.0.0.1", Port: int32(openPort)},
					{Name: "standby-stopped", Host: "127.0.0.1", Port: 1},
				},
			},
			Probe: resiliencev1alpha1.ProbeSpec{Protocol: resiliencev1alpha1.ProbeProtocolTCP},
		},
	}
	extSnap, changed := mgr.ProbeOnce(context.Background(), extPol)
	if !changed || !extSnap.ExternalHealthy || extSnap.ReadyTargets != 1 {
		t.Fatalf("expected external policy to be healthy with 1/2 targets (min=1), got %+v", extSnap)
	}

	// 2. ActiveStandby VIPBinding should detect media-a-0 on node-a, and detect Split-Brain if both bind VIP.
	asPol := &resiliencev1alpha1.WorkloadHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "media-ha", Namespace: "opsflow-system"},
		Spec: resiliencev1alpha1.WorkloadHealthPolicySpec{
			Mode: resiliencev1alpha1.PolicyModeActiveStandby,
			TargetRef: &resiliencev1alpha1.TargetReference{
				Namespace: "realtime",
				Kind:      "StatefulSet",
				LabelSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{"app": "media"},
				},
			},
			Probe: resiliencev1alpha1.ProbeSpec{
				Protocol: resiliencev1alpha1.ProbeProtocolPodReady,
				ActiveDetection: &resiliencev1alpha1.ActiveDetectionSpec{
					Method:        resiliencev1alpha1.ActiveDetectionVIPBinding,
					VIPAddress:    "192.0.2.18",
					ContainerName: "media-engine",
				},
			},
		},
	}

	asSnap, _ := mgr.ProbeOnce(context.Background(), asPol)
	if asSnap.ActivePod != "media-a-0" || asSnap.ActiveNode != "node-a" || asSnap.SplitBrain {
		t.Fatalf("expected media-a-0 on node-a as Active, got %+v", asSnap)
	}

	// Simulate Split-Brain (both pods claim VIP).
	execMock.outputs["media-b-0/media-engine"] = "2: eth0    inet 192.0.2.18/24"
	sbSnap, changed := mgr.ProbeOnce(context.Background(), asPol)
	if !changed || !sbSnap.SplitBrain {
		t.Fatalf("expected split-brain detection when both pods bind VIP, got %+v", sbSnap)
	}

	// 3. Verify VIPBinding path fallback (/usr/sbin/ip) and Standby PodReady=False compatibility.
	execMock.failFirstIp = true
	execMock.outputs["media-b-0/media-engine"] = "2: eth0    inet 192.0.2.19/24"
	podB.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
	podB.Status.ContainerStatuses = []corev1.ContainerStatus{
		{Name: "media-engine", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
	}
	_ = cl.Status().Update(context.Background(), podB)

	fbSnap, _ := mgr.ProbeOnce(context.Background(), asPol)
	if fbSnap.ActivePod != "media-a-0" || fbSnap.ReadyTargets != 2 || fbSnap.SplitBrain {
		t.Fatalf("expected VIPBinding sbin fallback & Standby PodReady=False healthy (2/2), got %+v", fbSnap)
	}
}
