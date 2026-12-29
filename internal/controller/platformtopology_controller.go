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
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	resiliencev1alpha1 "github.com/opsflow/opsflow-ha-operator/api/v1alpha1"
)

// PlatformTopologyReconciler aggregates WorkloadHealthPolicies across layers into a single platform health view.
type PlatformTopologyReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=resilience.opsflow.io,resources=platformtopologies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=resilience.opsflow.io,resources=platformtopologies/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=resilience.opsflow.io,resources=workloadhealthpolicies,verbs=get;list;watch

var orderedLayers = []resiliencev1alpha1.TopologyLayer{
	resiliencev1alpha1.LayerHostInfra,
	resiliencev1alpha1.LayerClusterInfra,
	resiliencev1alpha1.LayerIngress,
	resiliencev1alpha1.LayerVoiceControlAS,
	resiliencev1alpha1.LayerWebAPI,
}

func (r *PlatformTopologyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var topo resiliencev1alpha1.PlatformTopology
	if err := r.Get(ctx, req.NamespacedName, &topo); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	prevStatus := *topo.Status.DeepCopy()

	type layerAcc struct {
		total       int32
		ready       int32
		hasCritical bool
		hasDegraded bool
	}
	layerMap := make(map[resiliencev1alpha1.TopologyLayer]*layerAcc)

	var totalPolicies, readyPolicies int32
	var rootCauses []resiliencev1alpha1.RootCauseEntry
	var rootSummaryParts []string
	overallCritical := false
	overallDegraded := false

	for _, entry := range topo.Spec.Policies {
		totalPolicies++
		acc, ok := layerMap[entry.Layer]
		if !ok {
			acc = &layerAcc{}
			layerMap[entry.Layer] = acc
		}
		acc.total++

		var pol resiliencev1alpha1.WorkloadHealthPolicy
		err := r.Get(ctx, types.NamespacedName{Namespace: entry.Namespace, Name: entry.Name}, &pol)
		if err != nil {
			overallDegraded = true
			acc.hasDegraded = true
			rootCauses = append(rootCauses, resiliencev1alpha1.RootCauseEntry{
				Name:      entry.Name,
				Namespace: entry.Namespace,
				Layer:     entry.Layer,
				Phase:     resiliencev1alpha1.HealthPhasePending,
				Message:   "policy resource not found",
			})
			rootSummaryParts = append(rootSummaryParts, fmt.Sprintf("%s(NotFound)", entry.Name))
			continue
		}

		switch pol.Status.Phase {
		case resiliencev1alpha1.HealthPhaseHealthy:
			readyPolicies++
			acc.ready++

		case resiliencev1alpha1.HealthPhaseSuppressed:
			// Suppressed policies reduce ready count, but are intentionally excluded from RootCauses!
			overallDegraded = true
			acc.hasDegraded = true

		case resiliencev1alpha1.HealthPhaseCritical,
			resiliencev1alpha1.HealthPhaseCircuitOpen,
			resiliencev1alpha1.HealthPhaseFailingOver:
			overallCritical = true
			acc.hasCritical = true
			rootCauses = append(rootCauses, resiliencev1alpha1.RootCauseEntry{
				Name:      pol.Name,
				Namespace: pol.Namespace,
				Layer:     entry.Layer,
				Phase:     pol.Status.Phase,
				Message:   pol.Status.Message,
			})
			rootSummaryParts = append(rootSummaryParts, fmt.Sprintf("%s(%s)", pol.Name, pol.Status.Phase))

		default:
			overallDegraded = true
			acc.hasDegraded = true
			phase := pol.Status.Phase
			if phase == "" {
				phase = resiliencev1alpha1.HealthPhasePending
			}
			if phase != resiliencev1alpha1.HealthPhasePending {
				rootCauses = append(rootCauses, resiliencev1alpha1.RootCauseEntry{
					Name:      pol.Name,
					Namespace: pol.Namespace,
					Layer:     entry.Layer,
					Phase:     phase,
					Message:   pol.Status.Message,
				})
				rootSummaryParts = append(rootSummaryParts, fmt.Sprintf("%s(%s)", pol.Name, phase))
			}
		}
	}

	overallPhase := resiliencev1alpha1.HealthPhaseHealthy
	if overallCritical {
		overallPhase = resiliencev1alpha1.HealthPhaseCritical
	} else if overallDegraded || readyPolicies < totalPolicies {
		overallPhase = resiliencev1alpha1.HealthPhaseDegraded
	}

	var layerSummaries []resiliencev1alpha1.LayerSummary
	for _, l := range orderedLayers {
		acc, ok := layerMap[l]
		if !ok {
			continue
		}
		lp := resiliencev1alpha1.HealthPhaseHealthy
		if acc.hasCritical {
			lp = resiliencev1alpha1.HealthPhaseCritical
		} else if acc.hasDegraded || acc.ready < acc.total {
			lp = resiliencev1alpha1.HealthPhaseDegraded
		}
		layerSummaries = append(layerSummaries, resiliencev1alpha1.LayerSummary{
			Layer:         l,
			Phase:         lp,
			ReadyPolicies: acc.ready,
			TotalPolicies: acc.total,
		})
	}

	rootSummary := "None"
	if len(rootSummaryParts) > 0 {
		rootSummary = strings.Join(rootSummaryParts, ", ")
	}

	nowMeta := metav1.NewTime(time.Now().UTC())
	topo.Status.Phase = overallPhase
	topo.Status.ReadyPolicies = readyPolicies
	topo.Status.TotalPolicies = totalPolicies
	topo.Status.ReadyRatio = fmt.Sprintf("%d/%d", readyPolicies, totalPolicies)
	topo.Status.RootCauseSummary = rootSummary
	topo.Status.LayerSummaries = layerSummaries
	topo.Status.RootCauses = rootCauses

	condStatus := metav1.ConditionFalse
	if overallPhase == resiliencev1alpha1.HealthPhaseHealthy {
		condStatus = metav1.ConditionTrue
	}
	meta.SetStatusCondition(&topo.Status.Conditions, metav1.Condition{
		Type:               "PlatformHealthy",
		Status:             condStatus,
		ObservedGeneration: topo.Generation,
		Reason:             string(overallPhase),
		Message:            fmt.Sprintf("Platform %s (%s healthy, rootCauses: %s)", overallPhase, topo.Status.ReadyRatio, rootSummary),
	})

	// Only update LastUpdated when meaningful state changes to prevent infinite status write loops.
	statusChanged := prevStatus.Phase != topo.Status.Phase ||
		prevStatus.ReadyPolicies != topo.Status.ReadyPolicies ||
		prevStatus.TotalPolicies != topo.Status.TotalPolicies ||
		prevStatus.RootCauseSummary != topo.Status.RootCauseSummary ||
		!reflect.DeepEqual(prevStatus.LayerSummaries, topo.Status.LayerSummaries) ||
		!reflect.DeepEqual(prevStatus.RootCauses, topo.Status.RootCauses)

	if statusChanged {
		desiredStatus := topo.Status
		desiredStatus.LastUpdated = &nowMeta
		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var latest resiliencev1alpha1.PlatformTopology
			if getErr := r.Get(ctx, req.NamespacedName, &latest); getErr != nil {
				return getErr
			}
			latest.Status = desiredStatus
			return r.Status().Update(ctx, &latest)
		})
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	return ctrl.Result{}, nil
}

func (r *PlatformTopologyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&resiliencev1alpha1.PlatformTopology{}).
		Watches(
			&resiliencev1alpha1.WorkloadHealthPolicy{},
			handler.EnqueueRequestsFromMapFunc(r.enqueueTopologiesReferencingPolicy),
		).
		Complete(r)
}

func (r *PlatformTopologyReconciler) enqueueTopologiesReferencingPolicy(ctx context.Context, obj client.Object) []reconcile.Request {
	var topos resiliencev1alpha1.PlatformTopologyList
	if err := r.List(ctx, &topos); err != nil {
		return nil
	}
	var reqs []reconcile.Request
	for i := range topos.Items {
		t := &topos.Items[i]
		for _, entry := range t.Spec.Policies {
			if entry.Namespace == obj.GetNamespace() && entry.Name == obj.GetName() {
				reqs = append(reqs, reconcile.Request{
					NamespacedName: types.NamespacedName{Name: t.Name},
				})
				break
			}
		}
	}
	return reqs
}
