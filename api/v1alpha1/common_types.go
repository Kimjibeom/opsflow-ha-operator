/*
Copyright 2026 The OpsFlow Authors.
Licensed under the Apache License, Version 2.0.
*/

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// PolicyMode defines how a workload or infrastructure target is deployed and monitored.
// +kubebuilder:validation:Enum=Distributed;ActiveStandby;ExternalEndpoint;Singleton
type PolicyMode string

const (
	PolicyModeDistributed      PolicyMode = "Distributed"
	PolicyModeActiveStandby    PolicyMode = "ActiveStandby"
	PolicyModeExternalEndpoint PolicyMode = "ExternalEndpoint"
	PolicyModeSingleton        PolicyMode = "Singleton"
)

// HealthPhase represents the lifecycle health state of a policy or topology.
// +kubebuilder:validation:Enum=Pending;Healthy;Degraded;FailingOver;Recovering;CircuitOpen;Suppressed;Critical
type HealthPhase string

const (
	HealthPhasePending     HealthPhase = "Pending"
	HealthPhaseHealthy     HealthPhase = "Healthy"
	HealthPhaseDegraded    HealthPhase = "Degraded"
	HealthPhaseFailingOver HealthPhase = "FailingOver"
	HealthPhaseRecovering  HealthPhase = "Recovering"
	HealthPhaseCircuitOpen HealthPhase = "CircuitOpen"
	HealthPhaseSuppressed  HealthPhase = "Suppressed"
	HealthPhaseCritical    HealthPhase = "Critical"
)

// SeverityLevel defines alert severity filtering thresholds.
// +kubebuilder:validation:Enum=Info;Warning;Critical
type SeverityLevel string

const (
	SeverityInfo     SeverityLevel = "Info"
	SeverityWarning  SeverityLevel = "Warning"
	SeverityCritical SeverityLevel = "Critical"
)

// TopologyLayer categorizes policies in a PlatformTopology.
// +kubebuilder:validation:Enum=HostInfra;ClusterInfra;Ingress;VoiceControl-AS;WebAPI
type TopologyLayer string

const (
	LayerHostInfra      TopologyLayer = "HostInfra"
	LayerClusterInfra   TopologyLayer = "ClusterInfra"
	LayerIngress        TopologyLayer = "Ingress"
	LayerVoiceControlAS TopologyLayer = "VoiceControl-AS"
	LayerWebAPI         TopologyLayer = "WebAPI"
)

// PolicyReference references another policy, optionally across namespaces.
type PolicyReference struct {
	// Name of the referenced policy.
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// Namespace of the referenced policy. Defaults to the current policy's namespace when omitted.
	// +optional
	Namespace string `json:"namespace,omitempty"`
}

// SecretKeyReference references a specific key inside a Kubernetes Secret.
type SecretKeyReference struct {
	// Name of the Secret.
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// Namespace of the Secret. Defaults to the policy's namespace when omitted.
	// +optional
	Namespace string `json:"namespace,omitempty"`
	// Key inside Secret.data.
	// +kubebuilder:validation:MinLength=1
	Key string `json:"key"`
}

// TargetReference identifies Kubernetes workload resources monitored by a policy.
type TargetReference struct {
	// Namespace of target resources. Defaults to policy namespace if empty.
	// +optional
	Namespace string `json:"namespace,omitempty"`
	// Kind of Kubernetes workload: Deployment, StatefulSet, DaemonSet, or Pod.
	// +kubebuilder:validation:Enum=Deployment;StatefulSet;DaemonSet;Pod
	Kind string `json:"kind"`
	// Name targets a single resource. Optional when LabelSelector is used (e.g., dual Site A/B StatefulSets).
	// +optional
	Name string `json:"name,omitempty"`
	// LabelSelector selects multiple workloads or pods belonging to this logical component.
	// +optional
	LabelSelector *metav1.LabelSelector `json:"labelSelector,omitempty"`
}

// ExternalTarget defines an external or VIP host/port endpoint to probe.
type ExternalTarget struct {
	// Name is a human-readable identifier (e.g., "mariadb-vip", "ingress-external-vip").
	// +optional
	Name string `json:"name,omitempty"`
	// Host IP or DNS hostname.
	// +kubebuilder:validation:MinLength=1
	Host string `json:"host"`
	// Port TCP port number.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`
	// Scheme optional override for HTTP probes ("http" or "https").
	// +optional
	Scheme string `json:"scheme,omitempty"`
	// Path optional HTTP path when probing an HTTP endpoint on this target.
	// +optional
	Path string `json:"path,omitempty"`
}

// ExternalTargetsSpec configures external host/VIP checks.
type ExternalTargetsSpec struct {
	// Targets list of host:port endpoints.
	// +kubebuilder:validation:MinItems=1
	Targets []ExternalTarget `json:"targets"`
	// MinHealthyTargets minimum healthy endpoints required to be considered Healthy.
	// Useful for Keepalived/DRBD setups where standby daemons are intentionally stopped.
	// +kubebuilder:default=1
	// +optional
	MinHealthyTargets *int32 `json:"minHealthyTargets,omitempty"`
}

// ProbeProtocol defines how health checks are executed.
// +kubebuilder:validation:Enum=HTTP;TCP;Exec;PodReady;Webhook
type ProbeProtocol string

const (
	ProbeProtocolHTTP     ProbeProtocol = "HTTP"
	ProbeProtocolTCP      ProbeProtocol = "TCP"
	ProbeProtocolExec     ProbeProtocol = "Exec"
	ProbeProtocolPodReady ProbeProtocol = "PodReady"
	ProbeProtocolWebhook  ProbeProtocol = "Webhook"
)

// HTTPProbeSpec configures HTTP/HTTPS probing.
type HTTPProbeSpec struct {
	// Scheme ("http" or "https"). Defaults to "http".
	// +kubebuilder:default="http"
	// +optional
	Scheme string `json:"scheme,omitempty"`
	// Port target port on pod or host.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`
	// Path HTTP request path.
	// +kubebuilder:default="/"
	// +optional
	Path string `json:"path,omitempty"`
	// ExpectedStatus expected HTTP status code (defaults to 200; 200-399 accepted if 0).
	// +optional
	ExpectedStatus int32 `json:"expectedStatus,omitempty"`
	// Headers custom request headers.
	// +optional
	Headers map[string]string `json:"headers,omitempty"`
	// InsecureSkipVerify skips TLS certificate verification for self-signed internal endpoints.
	// +optional
	InsecureSkipVerify bool `json:"insecureSkipVerify,omitempty"`
}

// TCPProbeSpec configures TCP socket probing.
type TCPProbeSpec struct {
	// Port TCP port to connect.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`
}

// ExecProbeSpec configures command execution inside a container.
type ExecProbeSpec struct {
	// ContainerName specifies which container to exec into for multi-container pods.
	// +optional
	ContainerName string `json:"containerName,omitempty"`
	// Command command and arguments to run.
	// +kubebuilder:validation:MinItems=1
	Command []string `json:"command"`
	// ExpectedStdout optional substring expected in command stdout.
	// +optional
	ExpectedStdout string `json:"expectedStdout,omitempty"`
}

// WebhookProbeSpec configures external health check webhook calls.
type WebhookProbeSpec struct {
	// URL to query.
	// +kubebuilder:validation:MinLength=1
	URL string `json:"url"`
	// InsecureSkipVerify skips TLS verification.
	// +optional
	InsecureSkipVerify bool `json:"insecureSkipVerify,omitempty"`
}

// ActiveDetectionMethod specifies how the active instance is identified in ActiveStandby mode.
// +kubebuilder:validation:Enum=PodReady;Exec;HTTP;VIPBinding
type ActiveDetectionMethod string

const (
	ActiveDetectionPodReady   ActiveDetectionMethod = "PodReady"
	ActiveDetectionExec       ActiveDetectionMethod = "Exec"
	ActiveDetectionHTTP       ActiveDetectionMethod = "HTTP"
	ActiveDetectionVIPBinding ActiveDetectionMethod = "VIPBinding"
)

// ActiveDetectionSpec configures active node/pod identification for ActiveStandby workloads.
type ActiveDetectionSpec struct {
	// Method used to identify the active pod.
	Method ActiveDetectionMethod `json:"method"`
	// VIPAddress checks whether this Virtual IP is bound inside the pod's network namespace (for hostNetwork + VIP workloads).
	// +optional
	VIPAddress string `json:"vipAddress,omitempty"`
	// ContainerName target container for Exec or VIPBinding (`ip addr show`) inspection.
	// +optional
	ContainerName string `json:"containerName,omitempty"`
	// Command custom command executed when Method is Exec.
	// +optional
	Command []string `json:"command,omitempty"`
	// HTTPPort port used when Method is HTTP.
	// +optional
	HTTPPort int32 `json:"httpPort,omitempty"`
	// HTTPPath path used when Method is HTTP.
	// +optional
	HTTPPath string `json:"httpPath,omitempty"`
	// HTTPScheme ("http" or "https") when Method is HTTP.
	// +optional
	HTTPScheme string `json:"httpScheme,omitempty"`
	// MatchPattern substring matched against HTTP body or Exec stdout to determine Active role.
	// +optional
	MatchPattern string `json:"matchPattern,omitempty"`
	// InsecureSkipVerify skips TLS verification for HTTPS active detection.
	// +optional
	InsecureSkipVerify bool `json:"insecureSkipVerify,omitempty"`
}

// ProbeSpec defines health check timing, protocol, and ActiveStandby role detection.
type ProbeSpec struct {
	// Protocol used for health checking.
	// +kubebuilder:default="PodReady"
	Protocol ProbeProtocol `json:"protocol"`
	// HTTP probe configuration.
	// +optional
	HTTP *HTTPProbeSpec `json:"http,omitempty"`
	// TCP probe configuration.
	// +optional
	TCP *TCPProbeSpec `json:"tcp,omitempty"`
	// Exec probe configuration.
	// +optional
	Exec *ExecProbeSpec `json:"exec,omitempty"`
	// Webhook probe configuration.
	// +optional
	Webhook *WebhookProbeSpec `json:"webhook,omitempty"`
	// IntervalSeconds interval between background probes.
	// +kubebuilder:default=10
	// +kubebuilder:validation:Minimum=1
	// +optional
	IntervalSeconds int32 `json:"intervalSeconds,omitempty"`
	// TimeoutSeconds per-probe timeout.
	// +kubebuilder:default=5
	// +kubebuilder:validation:Minimum=1
	// +optional
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`
	// FailureThreshold consecutive probe failures before marking target unhealthy.
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=1
	// +optional
	FailureThreshold int32 `json:"failureThreshold,omitempty"`
	// SuccessThreshold consecutive probe successes before marking target healthy.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +optional
	SuccessThreshold int32 `json:"successThreshold,omitempty"`
	// ActiveDetection active role identification settings for ActiveStandby workloads.
	// +optional
	ActiveDetection *ActiveDetectionSpec `json:"activeDetection,omitempty"`
}

// FailoverStrategy controls whether the operator only observes engine-native HA or patches pod labels.
// +kubebuilder:validation:Enum=ObserveOnly;LabelPatch
type FailoverStrategy string

const (
	FailoverStrategyObserveOnly FailoverStrategy = "ObserveOnly"
	FailoverStrategyLabelPatch  FailoverStrategy = "LabelPatch"
)

// JobRunnerSpec defines an air-gap-friendly Kubernetes Job template for hooks and custom remediation.
type JobRunnerSpec struct {
	// Image container image to run.
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`
	// ImagePullPolicy defaults to Never or IfNotPresent in air-gapped clusters.
	// +kubebuilder:default="IfNotPresent"
	// +optional
	ImagePullPolicy corev1.PullPolicy `json:"imagePullPolicy,omitempty"`
	// Command entrypoint array.
	// +optional
	Command []string `json:"command,omitempty"`
	// Args arguments to the entrypoint.
	// +optional
	Args []string `json:"args,omitempty"`
	// ServiceAccountName optional ServiceAccount for the Job pod.
	// +optional
	ServiceAccountName string `json:"serviceAccountName,omitempty"`
	// TTLSecondsAfterFinished cleans up finished jobs automatically.
	// +kubebuilder:default=300
	// +optional
	TTLSecondsAfterFinished *int32 `json:"ttlSecondsAfterFinished,omitempty"`
}

// PostFailoverHookSpec defines optional actions triggered after a failover completes.
type PostFailoverHookSpec struct {
	// WebhookURL optional HTTP POST callback triggered on failover.
	// +optional
	WebhookURL string `json:"webhookURL,omitempty"`
	// Job optional Kubernetes Job created on failover.
	// +optional
	Job *JobRunnerSpec `json:"job,omitempty"`
}

// FailoverSpec configures ActiveStandby failover handling, split-brain detection, and hooks.
type FailoverSpec struct {
	// Strategy chooses ObserveOnly (native VIP/readiness HA) or LabelPatch (patches role=active|standby on pods).
	// +kubebuilder:default="ObserveOnly"
	// +optional
	Strategy FailoverStrategy `json:"strategy,omitempty"`
	// ActiveLabelKey label key patched onto pods when Strategy is LabelPatch.
	// +kubebuilder:default="resilience.opsflow.io/role"
	// +optional
	ActiveLabelKey string `json:"activeLabelKey,omitempty"`
	// DetectSplitBrain raises Critical status/alert when >=2 pods report Active or 0 pods report Active.
	// +kubebuilder:default=true
	// +optional
	DetectSplitBrain bool `json:"detectSplitBrain,omitempty"`
	// PostFailoverHook optional webhook or Job executed after failover.
	// +optional
	PostFailoverHook *PostFailoverHookSpec `json:"postFailoverHook,omitempty"`
}

// RemediationActionType defines a single automated self-healing step.
// +kubebuilder:validation:Enum=DeleteUnhealthyPod;RolloutRestart;RunRemediationJob
type RemediationActionType string

const (
	RemediationDeleteUnhealthyPod RemediationActionType = "DeleteUnhealthyPod"
	RemediationRolloutRestart     RemediationActionType = "RolloutRestart"
	RemediationRunJob             RemediationActionType = "RunRemediationJob"
)

// EvidenceCaptureSpec configures pre-remediation forensic snapshot collection (logs, termination state, K8s events)
// captured immediately before an unhealthy pod is deleted.
type EvidenceCaptureSpec struct {
	// Enabled toggles pre-deletion evidence capture (defaults to true when remediation is enabled).
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// TailLines number of trailing log lines to capture per container (default 80, max 500).
	// +kubebuilder:default=80
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=500
	// +optional
	TailLines int64 `json:"tailLines,omitempty"`
	// MaxRetainedPerPolicy maximum number of evidence ConfigMaps retained per policy (default 5, oldest auto-pruned).
	// +kubebuilder:default=5
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=50
	// +optional
	MaxRetainedPerPolicy int32 `json:"maxRetainedPerPolicy,omitempty"`
}

// RemediationSpec configures blast-radius-guarded self-healing policies.
type RemediationSpec struct {
	// Enabled toggles automated remediation actions.
	Enabled bool `json:"enabled"`
	// Actions ordered escalation steps (e.g. DeleteUnhealthyPod -> RolloutRestart -> RunRemediationJob).
	// +optional
	Actions []RemediationActionType `json:"actions,omitempty"`
	// RemediationJob job specification used when RunRemediationJob is triggered.
	// +optional
	RemediationJob *JobRunnerSpec `json:"remediationJob,omitempty"`
	// ProtectActivePod prevents deleting a currently Active pod in ActiveStandby mode to avoid call/session drops.
	// +kubebuilder:default=true
	// +optional
	ProtectActivePod *bool `json:"protectActivePod,omitempty"`
	// RespectStartupProbe defers remediation when a pod is still initializing or terminating.
	// +kubebuilder:default=true
	// +optional
	RespectStartupProbe *bool `json:"respectStartupProbe,omitempty"`
	// CooldownSeconds minimum wait duration after executing a remediation action.
	// +kubebuilder:default=180
	// +kubebuilder:validation:Minimum=0
	// +optional
	CooldownSeconds int32 `json:"cooldownSeconds,omitempty"`
	// MaxAttemptsPerHour circuit breaker limit; exceeding transitions policy to CircuitOpen.
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxAttemptsPerHour int32 `json:"maxAttemptsPerHour,omitempty"`
	// CaptureEvidence configures automatic pre-deletion forensic capture (pod logs, termination state, K8s events).
	// Defaults to enabled when omitted.
	// +optional
	CaptureEvidence *EvidenceCaptureSpec `json:"captureEvidence,omitempty"`
}
