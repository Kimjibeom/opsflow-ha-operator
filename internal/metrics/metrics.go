/*
Copyright 2026 The OpsFlow Authors.
Licensed under the Apache License, Version 2.0.
*/

package metrics

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

var (
	registerOnce sync.Once

	// WorkloadHealthStatus tracks 1 for Healthy, 0 for Unhealthy/Degraded/Critical/Suppressed.
	WorkloadHealthStatus = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "opsflow_workload_health_status",
			Help: "Current health status of a WorkloadHealthPolicy (1=Healthy, 0=Unhealthy).",
		},
		[]string{"namespace", "policy", "mode", "layer"},
	)

	// FailoverTotal counts observed or executed Active-Standby failovers.
	FailoverTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "opsflow_failover_total",
			Help: "Total number of Active-Standby failovers detected or executed.",
		},
		[]string{"namespace", "policy", "from_node", "to_node"},
	)

	// FailoverRTOSeconds records empirical failover Recovery Time Objective in seconds.
	FailoverRTOSeconds = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "opsflow_failover_rto_seconds",
			Help: "Measured Recovery Time Objective (RTO) in seconds for the latest failover.",
		},
		[]string{"namespace", "policy"},
	)

	// RemediationTotal counts automated self-healing executions by action and outcome.
	RemediationTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "opsflow_remediation_total",
			Help: "Total number of automated remediation actions attempted.",
		},
		[]string{"namespace", "policy", "action", "result"},
	)
)

// Register registers custom OpsFlow resilience metrics with the controller-runtime registry.
func Register() {
	registerOnce.Do(func() {
		crmetrics.Registry.MustRegister(
			WorkloadHealthStatus,
			FailoverTotal,
			FailoverRTOSeconds,
			RemediationTotal,
		)
	})
}

// SetWorkloadHealthStatus updates the health gauge for a policy while removing any stale series
// left behind if the policy's mode or layer was changed.
func SetWorkloadHealthStatus(namespace, policy, mode, layer string, val float64) {
	WorkloadHealthStatus.DeletePartialMatch(prometheus.Labels{
		"namespace": namespace,
		"policy":    policy,
	})
	WorkloadHealthStatus.WithLabelValues(namespace, policy, mode, layer).Set(val)
}

// DeletePolicyMetrics removes all Prometheus metric series associated with a deleted WorkloadHealthPolicy.
func DeletePolicyMetrics(namespace, policy string) {
	match := prometheus.Labels{
		"namespace": namespace,
		"policy":    policy,
	}
	WorkloadHealthStatus.DeletePartialMatch(match)
	FailoverTotal.DeletePartialMatch(match)
	FailoverRTOSeconds.DeletePartialMatch(match)
	RemediationTotal.DeletePartialMatch(match)
}
