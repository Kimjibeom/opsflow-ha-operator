/*
Copyright 2026 The OpsFlow Authors.
Licensed under the Apache License, Version 2.0.
*/

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// TopologyPolicyEntry binds a WorkloadHealthPolicy into an architectural layer of the platform.
type TopologyPolicyEntry struct {
	// Name of the WorkloadHealthPolicy.
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// Namespace of the WorkloadHealthPolicy.
	// +kubebuilder:validation:MinLength=1
	Namespace string `json:"namespace"`
	// Layer architectural tier of this component.
	Layer TopologyLayer `json:"layer"`
}

// PlatformTopologySpec defines the platform-wide aggregation of WorkloadHealthPolicies across namespaces.
type PlatformTopologySpec struct {
	// Policies list of WorkloadHealthPolicies grouped by architectural layer.
	// +kubebuilder:validation:MinItems=1
	Policies []TopologyPolicyEntry `json:"policies"`
}

// LayerSummary reports health rollup for a single architectural layer.
type LayerSummary struct {
	Layer         TopologyLayer `json:"layer"`
	Phase         HealthPhase   `json:"phase"`
	ReadyPolicies int32         `json:"readyPolicies"`
	TotalPolicies int32         `json:"totalPolicies"`
}

// RootCauseEntry describes an active root-cause failure (excluding downstream Suppressed policies).
type RootCauseEntry struct {
	Name      string        `json:"name"`
	Namespace string        `json:"namespace"`
	Layer     TopologyLayer `json:"layer"`
	Phase     HealthPhase   `json:"phase"`
	Message   string        `json:"message,omitempty"`
}

// PlatformTopologyStatus defines the observed platform-wide health summary.
type PlatformTopologyStatus struct {
	// Phase overall platform health: Healthy, Degraded, or Critical.
	// +optional
	Phase HealthPhase `json:"phase,omitempty"`
	// ReadyPolicies count of policies currently in Healthy phase.
	ReadyPolicies int32 `json:"readyPolicies"`
	// TotalPolicies total number of policies registered in this topology.
	TotalPolicies int32 `json:"totalPolicies"`
	// ReadyRatio formatted "readyPolicies/totalPolicies" for kubectl printcolumn display.
	// +optional
	ReadyRatio string `json:"readyRatio,omitempty"`
	// RootCauseSummary concise comma-separated root cause summary for kubectl output.
	// +optional
	RootCauseSummary string `json:"rootCauseSummary,omitempty"`
	// LayerSummaries per-layer health breakdown.
	// +optional
	LayerSummaries []LayerSummary `json:"layerSummaries,omitempty"`
	// RootCauses active non-suppressed failing policies.
	// +optional
	RootCauses []RootCauseEntry `json:"rootCauses,omitempty"`
	// LastUpdated timestamp when topology status was last evaluated.
	// +optional
	LastUpdated *metav1.Time `json:"lastUpdated,omitempty"`
	// Conditions standard Kubernetes conditions.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=ptopo
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Healthy",type=string,JSONPath=`.status.readyRatio`
// +kubebuilder:printcolumn:name="RootCauses",type=string,JSONPath=`.status.rootCauseSummary`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// PlatformTopology is the Schema for the cluster-scoped platformtopologies API.
type PlatformTopology struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   PlatformTopologySpec   `json:"spec,omitempty"`
	Status PlatformTopologyStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// PlatformTopologyList contains a list of PlatformTopology.
type PlatformTopologyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []PlatformTopology `json:"items"`
}

func init() {
	SchemeBuilder.Register(&PlatformTopology{}, &PlatformTopologyList{})
}
