/*
Copyright 2026 The OpsFlow Authors.
Licensed under the Apache License, Version 2.0.
*/

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// WebhookTLSConfig configures custom CA certificates or TLS verification skipping for internal webhooks.
type WebhookTLSConfig struct {
	// CASecretRef points to a Secret key containing PEM-encoded CA certificate(s).
	// +optional
	CASecretRef *SecretKeyReference `json:"caSecretRef,omitempty"`
	// InsecureSkipVerify skips server certificate verification (for air-gapped self-signed webhooks).
	// +optional
	InsecureSkipVerify bool `json:"insecureSkipVerify,omitempty"`
}

// WebhookChannelSpec defines a generic HTTP POST notification endpoint (Alertmanager, Teams, internal messenger).
type WebhookChannelSpec struct {
	// URL direct webhook endpoint (use URLSecretRef when URL contains sensitive tokens).
	// +optional
	URL string `json:"url,omitempty"`
	// URLSecretRef secret reference containing the webhook URL.
	// +optional
	URLSecretRef *SecretKeyReference `json:"urlSecretRef,omitempty"`
	// Headers custom HTTP headers (e.g. Authorization, Content-Type).
	// +optional
	Headers map[string]string `json:"headers,omitempty"`
	// BodyTemplate optional Go text/template rendering custom JSON/text payload.
	// Defaults to structured OpsFlow Alert JSON when omitted.
	// +optional
	BodyTemplate string `json:"bodyTemplate,omitempty"`
	// TimeoutSeconds HTTP client timeout.
	// +kubebuilder:default=10
	// +optional
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`
	// TLS custom CA or insecureSkipVerify options for private/air-gapped endpoints.
	// +optional
	TLS *WebhookTLSConfig `json:"tls,omitempty"`
}

// SlackChannelSpec configures Slack Incoming Webhook notifications.
type SlackChannelSpec struct {
	// WebhookSecretRef references the Secret holding the Slack Incoming Webhook URL.
	WebhookSecretRef SecretKeyReference `json:"webhookSecretRef"`
	// Channel optional Slack channel override.
	// +optional
	Channel string `json:"channel,omitempty"`
	// Mention optional user/group mention prefix (e.g. "<!here>", "<@U12345>").
	// +optional
	Mention string `json:"mention,omitempty"`
}

// NotificationChannelsSpec groups supported notification delivery channels.
type NotificationChannelsSpec struct {
	// Webhook generic HTTP POST webhook channel (recommended for air-gapped / internal messengers / Alertmanager).
	// +optional
	Webhook *WebhookChannelSpec `json:"webhook,omitempty"`
	// Slack Incoming Webhook channel.
	// +optional
	Slack *SlackChannelSpec `json:"slack,omitempty"`
}

// NotificationPolicySpec defines notification channels, severity thresholds, and deduplication rules.
type NotificationPolicySpec struct {
	// Channels configured delivery destinations.
	Channels NotificationChannelsSpec `json:"channels"`
	// SeverityFilter minimum alert severity to dispatch (Info, Warning, Critical).
	// +kubebuilder:default="Warning"
	// +optional
	SeverityFilter SeverityLevel `json:"severityFilter,omitempty"`
	// DedupWindowSeconds suppresses duplicate alerts for the same incident key within this window.
	// +kubebuilder:default=300
	// +kubebuilder:validation:Minimum=0
	// +optional
	DedupWindowSeconds int32 `json:"dedupWindowSeconds,omitempty"`
	// NotifyOnRecovery dispatches a Resolved notification with measured MTTR/RTO when a policy recovers.
	// +kubebuilder:default=true
	// +optional
	NotifyOnRecovery bool `json:"notifyOnRecovery,omitempty"`
}

// NotificationPolicyStatus defines the observed state of NotificationPolicy.
type NotificationPolicyStatus struct {
	// Ready indicates channel secrets/endpoints were validated.
	Ready bool `json:"ready"`
	// Message human-readable validation status.
	// +optional
	Message string `json:"message,omitempty"`
	// LastSentTime timestamp of last dispatched notification.
	// +optional
	LastSentTime *metav1.Time `json:"lastSentTime,omitempty"`
	// SentCount total alerts dispatched using this policy.
	// +optional
	SentCount int64 `json:"sentCount,omitempty"`
	// Conditions standard Kubernetes conditions.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=npol
// +kubebuilder:printcolumn:name="Severity",type=string,JSONPath=`.spec.severityFilter`
// +kubebuilder:printcolumn:name="Dedup(s)",type=integer,JSONPath=`.spec.dedupWindowSeconds`
// +kubebuilder:printcolumn:name="Ready",type=boolean,JSONPath=`.status.ready`
// +kubebuilder:printcolumn:name="Sent",type=integer,JSONPath=`.status.sentCount`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// NotificationPolicy is the Schema for the notificationpolicies API.
type NotificationPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   NotificationPolicySpec   `json:"spec,omitempty"`
	Status NotificationPolicyStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// NotificationPolicyList contains a list of NotificationPolicy.
type NotificationPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NotificationPolicy `json:"items"`
}

func init() {
	SchemeBuilder.Register(&NotificationPolicy{}, &NotificationPolicyList{})
}
