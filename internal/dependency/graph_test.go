/*
Copyright 2026 The OpsFlow Authors.
Licensed under the Apache License, Version 2.0.
*/

package dependency

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	resiliencev1alpha1 "github.com/opsflow/opsflow-ha-operator/api/v1alpha1"
)

func TestAnalyzer_TransitiveRootCauseAndIsolation(t *testing.T) {
	policies := []resiliencev1alpha1.WorkloadHealthPolicy{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "host-mariadb", Namespace: "opsflow-system"},
			Status: resiliencev1alpha1.WorkloadHealthPolicyStatus{
				Phase:   resiliencev1alpha1.HealthPhaseCritical,
				Message: "connection refused on 192.0.2.16:3306",
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "session-ha", Namespace: "opsflow-system"},
			Spec: resiliencev1alpha1.WorkloadHealthPolicySpec{
				DependsOn: []resiliencev1alpha1.PolicyReference{{Name: "host-mariadb"}},
			},
			Status: resiliencev1alpha1.WorkloadHealthPolicyStatus{
				Phase: resiliencev1alpha1.HealthPhaseSuppressed,
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "realtime-web", Namespace: "opsflow-system"},
			Spec: resiliencev1alpha1.WorkloadHealthPolicySpec{
				DependsOn: []resiliencev1alpha1.PolicyReference{{Name: "session-ha"}},
			},
			Status: resiliencev1alpha1.WorkloadHealthPolicyStatus{
				Phase: resiliencev1alpha1.HealthPhaseCritical,
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "platform-postgres", Namespace: "opsflow-system"},
			Status: resiliencev1alpha1.WorkloadHealthPolicyStatus{
				Phase: resiliencev1alpha1.HealthPhaseHealthy,
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "platform-web", Namespace: "opsflow-system"},
			Spec: resiliencev1alpha1.WorkloadHealthPolicySpec{
				DependsOn: []resiliencev1alpha1.PolicyReference{{Name: "platform-postgres"}},
			},
			Status: resiliencev1alpha1.WorkloadHealthPolicyStatus{
				Phase: resiliencev1alpha1.HealthPhaseHealthy,
			},
		},
	}

	analyzer := NewAnalyzer(policies)

	// Transitive chain realtime-web -> session-ha -> host-mariadb must identify host-mariadb as the true root cause.
	res := analyzer.Evaluate(&policies[2])
	if !res.Suppressed {
		t.Fatalf("expected realtime-web to be suppressed")
	}
	if res.RootCauseKey != "opsflow-system/host-mariadb" {
		t.Fatalf("expected root cause opsflow-system/host-mariadb, got %s", res.RootCauseKey)
	}

	// Unrelated dependency tree (platform-web -> platform-postgres) must NOT be suppressed.
	platRes := analyzer.Evaluate(&policies[4])
	if platRes.Suppressed {
		t.Fatalf("expected platform-web not to be suppressed, got %+v", platRes)
	}
}

func TestAnalyzer_CycleDetection(t *testing.T) {
	policies := []resiliencev1alpha1.WorkloadHealthPolicy{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "pol-a", Namespace: "default"},
			Spec: resiliencev1alpha1.WorkloadHealthPolicySpec{
				DependsOn: []resiliencev1alpha1.PolicyReference{{Name: "pol-b"}},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "pol-b", Namespace: "default"},
			Spec: resiliencev1alpha1.WorkloadHealthPolicySpec{
				DependsOn: []resiliencev1alpha1.PolicyReference{{Name: "pol-a"}},
			},
		},
	}

	analyzer := NewAnalyzer(policies)
	res := analyzer.Evaluate(&policies[0])
	if !res.CycleDetected {
		t.Fatalf("expected cycle to be detected")
	}
}
