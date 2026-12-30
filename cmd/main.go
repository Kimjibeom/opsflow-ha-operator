/*
Copyright 2026 The OpsFlow Authors.
Licensed under the Apache License, Version 2.0.
*/

package main

import (
	"flag"
	"os"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	_ "k8s.io/client-go/plugin/pkg/client/auth"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	resiliencev1alpha1 "github.com/opsflow/opsflow-ha-operator/api/v1alpha1"
	"github.com/opsflow/opsflow-ha-operator/internal/controller"
	"github.com/opsflow/opsflow-ha-operator/internal/metrics"
	"github.com/opsflow/opsflow-ha-operator/internal/notifier"
	"github.com/opsflow/opsflow-ha-operator/internal/prober"
	"github.com/opsflow/opsflow-ha-operator/internal/remediation"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(resiliencev1alpha1.AddToScheme(scheme))
}

func main() {
	var metricsAddr string
	var enableLeaderElection bool
	var probeAddr string
	var proberWorkers int

	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "The address the metric endpoint binds to.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", true,
		"Enable leader election for controller manager, ensuring only one active controller manager.")
	flag.IntVar(&proberWorkers, "prober-workers", 8, "Number of background asynchronous health prober worker goroutines.")

	opts := zap.Options{
		Development: false,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))
	metrics.Register()

	restCfg := ctrl.GetConfigOrDie()
	mgr, err := ctrl.NewManager(restCfg, ctrl.Options{
		Scheme: scheme,
		Metrics: metricsserver.Options{
			BindAddress: metricsAddr,
		},
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "opsflow-ha-operator.resilience.opsflow.io",
	})
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	podExec, err := prober.NewKubePodExecutor(restCfg)
	if err != nil {
		setupLog.Error(err, "unable to initialize pod executor")
		os.Exit(1)
	}

	proberMgr := prober.NewManager(mgr.GetClient(), podExec, proberWorkers)
	if err := mgr.Add(proberMgr); err != nil {
		setupLog.Error(err, "unable to register prober manager runnable")
		os.Exit(1)
	}

	logFetcher, err := remediation.NewKubePodLogFetcher(restCfg)
	if err != nil {
		setupLog.Error(err, "unable to initialize pod log fetcher")
		os.Exit(1)
	}

	notifierSvc := notifier.New(mgr.GetClient())
	remediatorSvc := remediation.New(mgr.GetClient()).WithLogFetcher(logFetcher)

	if err = (&controller.WorkloadHealthPolicyReconciler{
		Client:     mgr.GetClient(),
		Scheme:     mgr.GetScheme(),
		Recorder:   mgr.GetEventRecorderFor("opsflow-ha-operator"),
		Prober:     proberMgr,
		Notifier:   notifierSvc,
		Remediator: remediatorSvc,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "WorkloadHealthPolicy")
		os.Exit(1)
	}

	if err = (&controller.NotificationPolicyReconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "NotificationPolicy")
		os.Exit(1)
	}

	if err = (&controller.PlatformTopologyReconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "PlatformTopology")
		os.Exit(1)
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("starting manager", "proberWorkers", proberWorkers)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}
