/*
Copyright 2026 The OpsFlow Authors.
Licensed under the Apache License, Version 2.0.
*/

package notifier

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	resiliencev1alpha1 "github.com/opsflow/opsflow-ha-operator/api/v1alpha1"
)

func TestNotifier_DedupSeverityAndRecovery(t *testing.T) {
	var hits int32
	var lastBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		b, _ := io.ReadAll(r.Body)
		lastBody = string(b)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	n := New(nil).WithClock(func() time.Time { return now })

	np := &resiliencev1alpha1.NotificationPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "ops-alerts", Namespace: "opsflow-system"},
		Spec: resiliencev1alpha1.NotificationPolicySpec{
			SeverityFilter:     resiliencev1alpha1.SeverityWarning,
			DedupWindowSeconds: 300,
			NotifyOnRecovery:   true,
			Channels: resiliencev1alpha1.NotificationChannelsSpec{
				Webhook: &resiliencev1alpha1.WebhookChannelSpec{
					URL:          srv.URL,
					BodyTemplate: `{"status":"{{.Status}}","policy":"{{.PolicyName}}","rto":{{.FailoverRTOMs}}}`,
				},
			},
		},
	}

	// 1. Info severity should be filtered out when filter is Warning.
	sent, dedup, err := n.Notify(context.Background(), np, AlertEvent{
		Status:          AlertStatusFiring,
		Severity:        resiliencev1alpha1.SeverityInfo,
		PolicyName:      "web-api",
		PolicyNamespace: "opsflow-system",
		Phase:           resiliencev1alpha1.HealthPhaseHealthy,
	})
	if err != nil || sent || dedup {
		t.Fatalf("expected Info alert to be filtered out: sent=%v dedup=%v err=%v", sent, dedup, err)
	}

	// 2. Critical alert should be sent once and deduplicated within 300s.
	ev := AlertEvent{
		IncidentKey:     "opsflow-system/host-mariadb:Critical",
		Status:          AlertStatusFiring,
		Severity:        resiliencev1alpha1.SeverityCritical,
		PolicyName:      "host-mariadb",
		PolicyNamespace: "opsflow-system",
		Phase:           resiliencev1alpha1.HealthPhaseCritical,
		FailoverRTOMs:   1250,
	}
	sent, dedup, err = n.Notify(context.Background(), np, ev)
	if err != nil || !sent || dedup {
		t.Fatalf("expected initial Critical alert to dispatch: sent=%v dedup=%v err=%v", sent, dedup, err)
	}
	if !strings.Contains(lastBody, `"policy":"host-mariadb"`) || !strings.Contains(lastBody, `"rto":1250`) {
		t.Fatalf("unexpected rendered template body: %s", lastBody)
	}

	now = now.Add(60 * time.Second)
	sent, dedup, err = n.Notify(context.Background(), np, ev)
	if err != nil || sent || !dedup {
		t.Fatalf("expected duplicate alert within 300s window to be suppressed: sent=%v dedup=%v err=%v", sent, dedup, err)
	}

	// 3. Recovery alert should dispatch immediately and reset dedup window.
	sent, _, err = n.Notify(context.Background(), np, AlertEvent{
		IncidentKey:     "opsflow-system/host-mariadb:Resolved",
		Status:          AlertStatusResolved,
		Severity:        resiliencev1alpha1.SeverityInfo,
		PolicyName:      "host-mariadb",
		PolicyNamespace: "opsflow-system",
		Phase:           resiliencev1alpha1.HealthPhaseHealthy,
	})
	if err != nil || !sent {
		t.Fatalf("expected Resolved alert to dispatch: sent=%v err=%v", sent, err)
	}

	if atomic.LoadInt32(&hits) != 2 {
		t.Fatalf("expected exactly 2 HTTP deliveries (1 firing + 1 resolved), got %d", hits)
	}
}
