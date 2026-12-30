/*
Copyright 2026 The OpsFlow Authors.
Licensed under the Apache License, Version 2.0.
*/

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// WorkloadHealthPolicySpec defines the desired health monitoring, failover, and remediation state.
type WorkloadHealthPolicySpec struct {
	// Mode specifies workload architecture: Distributed, ActiveStandby, ExternalEndpoint, or Singleton.
	Mode PolicyMode `json:"mode"`

	// Layer optional architectural layer tag used for metrics and reporting.
	// +optional
	Layer TopologyLayer `json:"layer,omitempty"`

	// TargetRef identifies Kubernetes workload targets (used when Mode != ExternalEndpoint).
	// +optional
	TargetRef *TargetReference `json:"targetRef,omitempty"`

	// ExternalTargets specifies host/VIP endpoints (required for ExternalEndpoint mode; optional supplemental check for Ingress).
	// +optional
	ExternalTargets *ExternalTargetsSpec `json:"externalTargets,omitempty"`

	// DependsOn lists upstream WorkloadHealthPolicies. If any upstream dependency is Critical/Unhealthy,
	// remediation on this policy is suppressed (Suppressed) and root-cause alert deduplication applies.
	// +optional
	DependsOn []PolicyReference `json:"dependsOn,omitempty"`

	// CoLocatedWithPolicy links an Ingress/Daemon workload to an ActiveStandby policy's activeNode.
	// If the pod co-located on activeNode becomes unhealthy, this policy escalates immediately to Critical.
	// +optional
	CoLocatedWithPolicy *PolicyReference `json:"coLocatedWithPolicy,omitempty"`

	// Probe configures periodic health checks and ActiveStandby role detection.
	Probe ProbeSpec `json:"probe"`

	// Failover configures ActiveStandby observation, optional label switching, and split-brain detection.
	// +optional
	Failover *FailoverSpec `json:"failover,omitempty"`

	// Remediation configures blast-radius-guarded automated recovery.
	// +optional
	Remediation *RemediationSpec `json:"remediation,omitempty"`

	// NotificationRef references a NotificationPolicy for alerting.
	// +optional
	NotificationRef *PolicyReference `json:"notificationRef,omitempty"`
}

// WorkloadHealthPolicyStatus defines the observed state of WorkloadHealthPolicy.
type WorkloadHealthPolicyStatus struct {
	// Phase current health state of the policy.
	// +optional
	Phase HealthPhase `json:"phase,omitempty"`

	// ReadyTargets number of healthy pods or endpoints.
	// +optional
	ReadyTargets int32 `json:"readyTargets"`

	// TotalTargets total discovered pods or endpoints.
	// +optional
	TotalTargets int32 `json:"totalTargets"`

	// ActiveNode node currently hosting the Active instance (ActiveStandby mode).
	// +optional
	ActiveNode string `json:"activeNode,omitempty"`

	// ActivePod pod currently acting as Active (ActiveStandby mode).
	// +optional
	ActivePod string `json:"activePod,omitempty"`

	// FailoverInProgressSince records when an Active outage was first observed for empirical RTO calculation.
	// +optional
	FailoverInProgressSince *metav1.Time `json:"failoverInProgressSince,omitempty"`

	// PreviousActiveNode remembers the prior active node before a failover.
	// +optional
	PreviousActiveNode string `json:"previousActiveNode,omitempty"`

	// LastFailoverTime timestamp of the most recent completed failover.
	// +optional
	LastFailoverTime *metav1.Time `json:"lastFailoverTime,omitempty"`

	// LastFailoverDurationMs empirical Recovery Time Objective (RTO) in milliseconds.
	// +optional
	LastFailoverDurationMs int64 `json:"lastFailoverDurationMs,omitempty"`

	// UnhealthySince records when the current unhealthy episode began (for MTTR reporting on recovery).
	// +optional
	UnhealthySince *metav1.Time `json:"unhealthySince,omitempty"`

	// RemediationCountLastHour number of automated recovery actions executed in the sliding 1-hour window.
	// +optional
	RemediationCountLastHour int32 `json:"remediationCountLastHour"`

	// RemediationHistory timestamps of recent remediation actions within the last hour.
	// +optional
	RemediationHistory []metav1.Time `json:"remediationHistory,omitempty"`

	// LastRemediationTime timestamp of the latest remediation action.
	// +optional
	LastRemediationTime *metav1.Time `json:"lastRemediationTime,omitempty"`

	// LastRemediationAction name of the last executed remediation step.
	// +optional
	LastRemediationAction string `json:"lastRemediationAction,omitempty"`

	// LastEvidenceRef references the most recent pre-remediation forensic evidence ConfigMap ("namespace/name").
	// +optional
	LastEvidenceRef string `json:"lastEvidenceRef,omitempty"`

	// EscalationStep current index into spec.remediation.actions.
	// +optional
	EscalationStep int32 `json:"escalationStep,omitempty"`

	// SuppressedBy upstream root-cause policy key ("namespace/name") when Phase is Suppressed.
	// +optional
	SuppressedBy string `json:"suppressedBy,omitempty"`

	// Message human-readable status summary.
	// +optional
	Message string `json:"message,omitempty"`

	// ObservedGeneration most recent generation observed by the controller.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions standard Kubernetes conditions.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=whp
// +kubebuilder:printcolumn:name="Mode",type=string,JSONPath=`.spec.mode`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Ready",type=integer,JSONPath=`.status.readyTargets`
// +kubebuilder:printcolumn:name="Total",type=integer,JSONPath=`.status.totalTargets`
// +kubebuilder:printcolumn:name="ActiveNode",type=string,JSONPath=`.status.activeNode`
// +kubebuilder:printcolumn:name="RTO(ms)",type=integer,JSONPath=`.status.lastFailoverDurationMs`
// +kubebuilder:printcolumn:name="Remediations(1h)",type=integer,JSONPath=`.status.remediationCountLastHour`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// WorkloadHealthPolicy is the Schema for the workloadhealthpolicies API.
type WorkloadHealthPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   WorkloadHealthPolicySpec   `json:"spec,omitempty"`
	Status WorkloadHealthPolicyStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// WorkloadHealthPolicyList contains a list of WorkloadHealthPolicy.
type WorkloadHealthPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []WorkloadHealthPolicy `json:"items"`
}

func init() {
	SchemeBuilder.Register(&WorkloadHealthPolicy{}, &WorkloadHealthPolicyList{})
}
