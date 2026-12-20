/*
Copyright 2026 The OpsFlow Authors.
Licensed under the Apache License, Version 2.0.
*/

package dependency

import (
	"fmt"
	"strings"

	resiliencev1alpha1 "github.com/opsflow/opsflow-ha-operator/api/v1alpha1"
)

// Key returns the canonical "namespace/name" identifier for a policy.
func Key(namespace, name string) string {
	return fmt.Sprintf("%s/%s", namespace, name)
}

// ResolveRefKey resolves a PolicyReference relative to a default namespace.
func ResolveRefKey(defaultNamespace string, ref resiliencev1alpha1.PolicyReference) string {
	ns := ref.Namespace
	if ns == "" {
		ns = defaultNamespace
	}
	return Key(ns, ref.Name)
}

// EvaluationResult describes whether an upstream dependency outage suppresses a policy.
type EvaluationResult struct {
	Suppressed      bool
	RootCauseKey    string
	RootCausePhase  resiliencev1alpha1.HealthPhase
	RootCauseReason string
	CycleDetected   bool
	CyclePath       []string
}

// Analyzer evaluates cross-namespace WorkloadHealthPolicy dependency DAGs.
type Analyzer struct {
	policies map[string]*resiliencev1alpha1.WorkloadHealthPolicy
}

// NewAnalyzer builds a dependency analyzer over a snapshot of WorkloadHealthPolicies.
func NewAnalyzer(items []resiliencev1alpha1.WorkloadHealthPolicy) *Analyzer {
	m := make(map[string]*resiliencev1alpha1.WorkloadHealthPolicy, len(items))
	for i := range items {
		p := &items[i]
		m[Key(p.Namespace, p.Name)] = p
	}
	return &Analyzer{policies: m}
}

// DetectCycle checks if startKey participates in or reaches a dependency cycle.
func (a *Analyzer) DetectCycle(startKey string) ([]string, bool) {
	const (
		stateUnvisited = 0
		stateVisiting  = 1
		stateVisited   = 2
	)
	state := make(map[string]int, len(a.policies))
	var stack []string

	var dfs func(curr string) ([]string, bool)
	dfs = func(curr string) ([]string, bool) {
		state[curr] = stateVisiting
		stack = append(stack, curr)

		pol, ok := a.policies[curr]
		if ok {
			for _, dep := range pol.Spec.DependsOn {
				depKey := ResolveRefKey(pol.Namespace, dep)
				if state[depKey] == stateVisiting {
					cycle := append([]string{}, stack...)
					cycle = append(cycle, depKey)
					return cycle, true
				}
				if state[depKey] == stateUnvisited {
					if cycle, found := dfs(depKey); found {
						return cycle, true
					}
				}
			}
		}

		stack = stack[:len(stack)-1]
		state[curr] = stateVisited
		return nil, false
	}

	return dfs(startKey)
}

// Evaluate checks all transitive upstream dependencies of policy.
// If an upstream policy is experiencing a blocking outage, it returns the deepest root-cause ancestor.
func (a *Analyzer) Evaluate(policy *resiliencev1alpha1.WorkloadHealthPolicy) EvaluationResult {
	startKey := Key(policy.Namespace, policy.Name)
	if cycle, found := a.DetectCycle(startKey); found {
		return EvaluationResult{
			CycleDetected: true,
			CyclePath:     cycle,
		}
	}

	visited := make(map[string]bool)
	var findRootOutage func(p *resiliencev1alpha1.WorkloadHealthPolicy) *resiliencev1alpha1.WorkloadHealthPolicy
	findRootOutage = func(p *resiliencev1alpha1.WorkloadHealthPolicy) *resiliencev1alpha1.WorkloadHealthPolicy {
		for _, dep := range p.Spec.DependsOn {
			depKey := ResolveRefKey(p.Namespace, dep)
			if visited[depKey] {
				continue
			}
			visited[depKey] = true
			up, exists := a.policies[depKey]
			if !exists {
				continue
			}
			// Always check deeper ancestors first so we report the true root cause rather than an intermediate suppressed node.
			if deeper := findRootOutage(up); deeper != nil {
				return deeper
			}
			if IsBlockingOutage(up) {
				return up
			}
		}
		return nil
	}

	root := findRootOutage(policy)
	if root == nil {
		return EvaluationResult{}
	}

	rootKey := Key(root.Namespace, root.Name)
	reason := strings.TrimSpace(root.Status.Message)
	if reason == "" {
		reason = fmt.Sprintf("upstream policy %s is %s", rootKey, root.Status.Phase)
	}
	return EvaluationResult{
		Suppressed:      true,
		RootCauseKey:    rootKey,
		RootCausePhase:  root.Status.Phase,
		RootCauseReason: reason,
	}
}

// IsBlockingOutage returns true when an upstream policy is down/failing in a way that impacts dependents.
func IsBlockingOutage(p *resiliencev1alpha1.WorkloadHealthPolicy) bool {
	switch p.Status.Phase {
	case resiliencev1alpha1.HealthPhaseCritical,
		resiliencev1alpha1.HealthPhaseCircuitOpen,
		resiliencev1alpha1.HealthPhaseFailingOver:
		return true
	case resiliencev1alpha1.HealthPhaseDegraded,
		resiliencev1alpha1.HealthPhaseRecovering:
		return p.Status.TotalTargets > 0 && p.Status.ReadyTargets == 0
	default:
		return false
	}
}
