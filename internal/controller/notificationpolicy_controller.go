/*
Copyright 2026 The OpsFlow Authors.
Licensed under the Apache License, Version 2.0.
*/

package controller

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	resiliencev1alpha1 "github.com/opsflow/opsflow-ha-operator/api/v1alpha1"
)

// NotificationPolicyReconciler validates and reconciles NotificationPolicy resources.
type NotificationPolicyReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=resilience.opsflow.io,resources=notificationpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=resilience.opsflow.io,resources=notificationpolicies/status,verbs=get;update;patch

func (r *NotificationPolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var np resiliencev1alpha1.NotificationPolicy
	if err := r.Get(ctx, req.NamespacedName, &np); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	prevStatus := *np.Status.DeepCopy()
	var errs []string
	configuredChannels := 0

	if wh := np.Spec.Channels.Webhook; wh != nil {
		configuredChannels++
		if strings.TrimSpace(wh.URL) == "" && wh.URLSecretRef == nil {
			errs = append(errs, "webhook requires either url or urlSecretRef")
		}
		if wh.URLSecretRef != nil {
			if err := r.validateSecretKey(ctx, np.Namespace, *wh.URLSecretRef); err != nil {
				errs = append(errs, fmt.Sprintf("webhook urlSecretRef: %v", err))
			}
		}
		if wh.TLS != nil && wh.TLS.CASecretRef != nil {
			if err := r.validateSecretKey(ctx, np.Namespace, *wh.TLS.CASecretRef); err != nil {
				errs = append(errs, fmt.Sprintf("webhook tls.caSecretRef: %v", err))
			}
		}
	}

	if sl := np.Spec.Channels.Slack; sl != nil {
		configuredChannels++
		if err := r.validateSecretKey(ctx, np.Namespace, sl.WebhookSecretRef); err != nil {
			errs = append(errs, fmt.Sprintf("slack webhookSecretRef: %v", err))
		}
	}

	if configuredChannels == 0 {
		errs = append(errs, "at least one notification channel (webhook or slack) must be configured")
	}

	condStatus := metav1.ConditionTrue
	condReason := "ChannelsValidated"
	msg := fmt.Sprintf("%d notification channel(s) ready", configuredChannels)
	np.Status.Ready = true

	if len(errs) > 0 {
		np.Status.Ready = false
		condStatus = metav1.ConditionFalse
		condReason = "InvalidConfiguration"
		msg = strings.Join(errs, "; ")
	}
	np.Status.Message = msg

	meta.SetStatusCondition(&np.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             condStatus,
		ObservedGeneration: np.Generation,
		Reason:             condReason,
		Message:            msg,
	})

	if !reflect.DeepEqual(prevStatus, np.Status) {
		ready := np.Status.Ready
		message := np.Status.Message
		gen := np.Generation
		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var latest resiliencev1alpha1.NotificationPolicy
			if getErr := r.Get(ctx, req.NamespacedName, &latest); getErr != nil {
				return getErr
			}
			latest.Status.Ready = ready
			latest.Status.Message = message
			meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
				Type:               "Ready",
				Status:             condStatus,
				ObservedGeneration: gen,
				Reason:             condReason,
				Message:            message,
			})
			return r.Status().Update(ctx, &latest)
		})
		if err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{}, nil
}

func (r *NotificationPolicyReconciler) validateSecretKey(ctx context.Context, defaultNS string, ref resiliencev1alpha1.SecretKeyReference) error {
	ns := ref.Namespace
	if ns == "" {
		ns = defaultNS
	}
	var sec corev1.Secret
	if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: ref.Name}, &sec); err != nil {
		return err
	}
	if _, ok := sec.Data[ref.Key]; !ok {
		return fmt.Errorf("key %q missing in Secret %s/%s", ref.Key, ns, ref.Name)
	}
	return nil
}

func (r *NotificationPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&resiliencev1alpha1.NotificationPolicy{}).
		Complete(r)
}
