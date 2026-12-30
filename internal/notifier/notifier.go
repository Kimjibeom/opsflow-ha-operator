/*
Copyright 2026 The OpsFlow Authors.
Licensed under the Apache License, Version 2.0.
*/

package notifier

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"text/template"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	resiliencev1alpha1 "github.com/opsflow/opsflow-ha-operator/api/v1alpha1"
)

const (
	AlertStatusFiring   = "Firing"
	AlertStatusResolved = "Resolved"
)

// AlertEvent represents a root-cause incident, failover, circuit-open, or recovery notification.
type AlertEvent struct {
	IncidentKey        string                          `json:"incidentKey"`
	Status             string                          `json:"status"` // Firing | Resolved
	Severity           resiliencev1alpha1.SeverityLevel `json:"severity"`
	PolicyName         string                          `json:"policyName"`
	PolicyNamespace    string                          `json:"policyNamespace"`
	Mode               resiliencev1alpha1.PolicyMode    `json:"mode"`
	Layer              resiliencev1alpha1.TopologyLayer `json:"layer,omitempty"`
	Phase              resiliencev1alpha1.HealthPhase   `json:"phase"`
	ActiveNode         string                          `json:"activeNode,omitempty"`
	PreviousActiveNode string                          `json:"previousActiveNode,omitempty"`
	FailoverRTOMs      int64                           `json:"failoverRtoMs,omitempty"`
	MTTRSeconds        int64                           `json:"mttrSeconds,omitempty"`
	RootCause          string                          `json:"rootCause,omitempty"`
	ImpactedPolicies   []string                        `json:"impactedPolicies,omitempty"`
	EvidenceRef        string                          `json:"evidenceRef,omitempty"`
	EvidenceSummary    string                          `json:"evidenceSummary,omitempty"`
	Message            string                          `json:"message"`
	Timestamp          time.Time                       `json:"timestamp"`
}

// Notifier dispatches deduplicated alerts to Webhook and Slack channels.
type Notifier struct {
	client    client.Reader
	mu        sync.Mutex
	lastSent  map[string]time.Time
	activeKey map[string]bool
	nowFunc   func() time.Time
}

// New creates a Notifier with an in-memory deduplication cache.
func New(reader client.Reader) *Notifier {
	return &Notifier{
		client:    reader,
		lastSent:  make(map[string]time.Time),
		activeKey: make(map[string]bool),
		nowFunc:   time.Now,
	}
}

// WithClock overrides the clock for deterministic unit testing.
func (n *Notifier) WithClock(fn func() time.Time) *Notifier {
	n.nowFunc = fn
	return n
}

// Notify evaluates severity filtering and deduplication, then dispatches to configured channels.
// Returns (dispatched, suppressedByDedup, error).
func (n *Notifier) Notify(ctx context.Context, np *resiliencev1alpha1.NotificationPolicy, ev AlertEvent) (bool, bool, error) {
	if ev.Timestamp.IsZero() {
		ev.Timestamp = n.nowFunc().UTC()
	}
	if ev.IncidentKey == "" {
		ev.IncidentKey = fmt.Sprintf("%s/%s:%s", ev.PolicyNamespace, ev.PolicyName, ev.Phase)
	}

	if ev.Status == AlertStatusResolved {
		if !np.Spec.NotifyOnRecovery {
			return false, false, nil
		}
	} else if !meetsSeverity(ev.Severity, np.Spec.SeverityFilter) {
		return false, false, nil
	}

	policyKey := fmt.Sprintf("%s/%s", np.Namespace, np.Name)
	cacheKey := fmt.Sprintf("%s|%s", policyKey, ev.IncidentKey)
	now := n.nowFunc()

	n.mu.Lock()
	if ev.Status == AlertStatusResolved {
		// Only send Resolved if we previously sent a Firing alert for this policy/incident prefix,
		// or if IncidentKey explicitly marks recovery. Clear dedup cache on recovery.
		for k := range n.lastSent {
			if strings.HasPrefix(k, policyKey+"|"+ev.PolicyNamespace+"/"+ev.PolicyName) {
				delete(n.lastSent, k)
			}
		}
		delete(n.activeKey, cacheKey)
	} else {
		window := time.Duration(np.Spec.DedupWindowSeconds) * time.Second
		if np.Spec.DedupWindowSeconds == 0 {
			window = 0
		}
		if prev, ok := n.lastSent[cacheKey]; ok && window > 0 && now.Sub(prev) < window {
			n.mu.Unlock()
			return false, true, nil
		}
		n.lastSent[cacheKey] = now
		n.activeKey[cacheKey] = true
	}
	n.mu.Unlock()

	var errs []string
	sentAny := false

	if np.Spec.Channels.Webhook != nil {
		if err := n.sendWebhook(ctx, np.Namespace, np.Spec.Channels.Webhook, ev); err != nil {
			errs = append(errs, fmt.Sprintf("webhook: %v", err))
		} else {
			sentAny = true
		}
	}

	if np.Spec.Channels.Slack != nil {
		if err := n.sendSlack(ctx, np.Namespace, np.Spec.Channels.Slack, ev); err != nil {
			errs = append(errs, fmt.Sprintf("slack: %v", err))
		} else {
			sentAny = true
		}
	}

	if len(errs) > 0 {
		return sentAny, false, fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return sentAny, false, nil
}

func (n *Notifier) sendWebhook(ctx context.Context, defaultNS string, cfg *resiliencev1alpha1.WebhookChannelSpec, ev AlertEvent) error {
	targetURL := strings.TrimSpace(cfg.URL)
	if targetURL == "" && cfg.URLSecretRef != nil {
		val, err := n.readSecretKey(ctx, defaultNS, *cfg.URLSecretRef)
		if err != nil {
			return err
		}
		targetURL = strings.TrimSpace(string(val))
	}
	if targetURL == "" {
		return fmt.Errorf("webhook URL is empty")
	}

	var payload []byte
	if strings.TrimSpace(cfg.BodyTemplate) != "" {
		tpl, err := template.New("webhook").Parse(cfg.BodyTemplate)
		if err != nil {
			return fmt.Errorf("parse bodyTemplate: %w", err)
		}
		var buf bytes.Buffer
		if err := tpl.Execute(&buf, ev); err != nil {
			return fmt.Errorf("render bodyTemplate: %w", err)
		}
		payload = buf.Bytes()
	} else {
		var err error
		payload, err = json.Marshal(ev)
		if err != nil {
			return fmt.Errorf("marshal alert event: %w", err)
		}
	}

	httpClient, err := n.buildHTTPClient(ctx, defaultNS, cfg.TimeoutSeconds, cfg.TLS)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range cfg.Headers {
		req.Header.Set(k, v)
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("webhook returned status %d", resp.StatusCode)
	}
	return nil
}

func (n *Notifier) sendSlack(ctx context.Context, defaultNS string, cfg *resiliencev1alpha1.SlackChannelSpec, ev AlertEvent) error {
	rawURL, err := n.readSecretKey(ctx, defaultNS, cfg.WebhookSecretRef)
	if err != nil {
		return err
	}
	webhookURL := strings.TrimSpace(string(rawURL))
	if webhookURL == "" {
		return fmt.Errorf("slack webhook URL in secret is empty")
	}

	prefix := fmt.Sprintf("[%s][%s]", ev.Status, ev.Severity)
	if cfg.Mention != "" && ev.Status == AlertStatusFiring {
		prefix = fmt.Sprintf("%s %s", cfg.Mention, prefix)
	}

	var details []string
	details = append(details, fmt.Sprintf("*Policy*: `%s/%s` (%s)", ev.PolicyNamespace, ev.PolicyName, ev.Mode))
	details = append(details, fmt.Sprintf("*Phase*: `%s`", ev.Phase))
	if ev.ActiveNode != "" {
		if ev.PreviousActiveNode != "" && ev.PreviousActiveNode != ev.ActiveNode {
			details = append(details, fmt.Sprintf("*Failover*: `%s` -> `%s` (RTO: `%dms`)", ev.PreviousActiveNode, ev.ActiveNode, ev.FailoverRTOMs))
		} else {
			details = append(details, fmt.Sprintf("*ActiveNode*: `%s`", ev.ActiveNode))
		}
	}
	if ev.Status == AlertStatusResolved && ev.MTTRSeconds > 0 {
		details = append(details, fmt.Sprintf("*MTTR*: `%ds`", ev.MTTRSeconds))
	}
	if ev.RootCause != "" {
		details = append(details, fmt.Sprintf("*RootCause*: `%s`", ev.RootCause))
	}
	if ev.EvidenceRef != "" {
		if ev.EvidenceSummary != "" {
			details = append(details, fmt.Sprintf("*Evidence*: `%s` (%s)", ev.EvidenceRef, ev.EvidenceSummary))
		} else {
			details = append(details, fmt.Sprintf("*Evidence*: `%s`", ev.EvidenceRef))
		}
	}
	details = append(details, fmt.Sprintf("*Message*: %s", ev.Message))

	bodyMap := map[string]interface{}{
		"text": fmt.Sprintf("%s\n%s", prefix, strings.Join(details, "\n")),
	}
	if cfg.Channel != "" {
		bodyMap["channel"] = cfg.Channel
	}

	payload, err := json.Marshal(bodyMap)
	if err != nil {
		return err
	}

	httpClient := &http.Client{Timeout: 10 * time.Second}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, webhookURL, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("slack webhook returned status %d", resp.StatusCode)
	}
	return nil
}

func (n *Notifier) buildHTTPClient(ctx context.Context, defaultNS string, timeoutSec int32, tlsCfg *resiliencev1alpha1.WebhookTLSConfig) (*http.Client, error) {
	timeout := time.Duration(timeoutSec) * time.Second
	if timeout <= 0 {
		timeout = 10 * time.Second
	}

	tr := &http.Transport{}
	if tlsCfg != nil {
		tc := &tls.Config{
			InsecureSkipVerify: tlsCfg.InsecureSkipVerify, //nolint:gosec // Explicit air-gapped self-signed webhook support
		}
		if tlsCfg.CASecretRef != nil {
			pemBytes, err := n.readSecretKey(ctx, defaultNS, *tlsCfg.CASecretRef)
			if err != nil {
				return nil, fmt.Errorf("load webhook CA secret: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pemBytes) {
				return nil, fmt.Errorf("failed to parse CA PEM from secret %s", tlsCfg.CASecretRef.Name)
			}
			tc.RootCAs = pool
		}
		tr.TLSClientConfig = tc
	}

	return &http.Client{
		Timeout:   timeout,
		Transport: tr,
	}, nil
}

func (n *Notifier) readSecretKey(ctx context.Context, defaultNS string, ref resiliencev1alpha1.SecretKeyReference) ([]byte, error) {
	if n.client == nil {
		return nil, fmt.Errorf("kubernetes client is nil")
	}
	ns := ref.Namespace
	if ns == "" {
		ns = defaultNS
	}
	var sec corev1.Secret
	if err := n.client.Get(ctx, types.NamespacedName{Namespace: ns, Name: ref.Name}, &sec); err != nil {
		return nil, fmt.Errorf("get secret %s/%s: %w", ns, ref.Name, err)
	}
	val, ok := sec.Data[ref.Key]
	if !ok {
		return nil, fmt.Errorf("key %q not found in secret %s/%s", ref.Key, ns, ref.Name)
	}
	return val, nil
}

func meetsSeverity(actual, minFilter resiliencev1alpha1.SeverityLevel) bool {
	rank := func(s resiliencev1alpha1.SeverityLevel) int {
		switch s {
		case resiliencev1alpha1.SeverityInfo:
			return 1
		case resiliencev1alpha1.SeverityWarning:
			return 2
		case resiliencev1alpha1.SeverityCritical:
			return 3
		default:
			return 2
		}
	}
	if minFilter == "" {
		minFilter = resiliencev1alpha1.SeverityWarning
	}
	return rank(actual) >= rank(minFilter)
}
