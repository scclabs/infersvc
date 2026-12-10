/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"crypto/tls"
	"flag"
	"os"

	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/internal/controller"
	"github.com/scclabs/infersvc/internal/rollout"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1.AddToScheme(scheme))
}

func main() {
	var metricsAddr string
	var probeAddr string
	var enableLeaderElection bool
	var enableHTTP2 bool
	var enableWebhooks bool
	var kubeAPIQPS float64
	var kubeAPIBurst int
	var maxConcurrentReconciles int
	var prometheusAddress string
	var enableRolloutHTTP bool
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false, "Enable leader election for controller manager.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false, "If set, HTTP/2 will be enabled for the metrics server.")
	flag.BoolVar(&enableWebhooks, "enable-webhooks", false, "Serve admission webhooks (requires serving certs).")
	flag.Float64Var(&kubeAPIQPS, "kube-api-qps", 100, "Maximum sustained QPS to the Kubernetes API server.")
	flag.IntVar(&kubeAPIBurst, "kube-api-burst", 200, "Maximum burst requests to the Kubernetes API server.")
	flag.IntVar(&maxConcurrentReconciles, "max-concurrent-reconciles", 8, "Maximum concurrent reconciles per controller.")
	flag.StringVar(&prometheusAddress, "prometheus-address", inferpack.DefaultPrometheusAddress,
		"Default Prometheus server address for KEDA autoscaling triggers.")
	flag.BoolVar(&enableRolloutHTTP, "enable-rollout-http-control", false,
		"Enable direct HTTP engine control calls (/sleep, /update_weights, /reset_prefix_cache, /wake_up) in RolloutChannel.")
	opts := zap.Options{Development: true}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	var tlsOpts []func(*tls.Config)
	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, func(c *tls.Config) {
			c.NextProtos = []string{"http/1.1"}
		})
	}

	restCfg := ctrl.GetConfigOrDie()
	restCfg.QPS = float32(kubeAPIQPS)
	restCfg.Burst = kubeAPIBurst

	mgr, err := ctrl.NewManager(restCfg, ctrl.Options{
		Scheme: scheme,
		// Restrict informers to managed workloads and strip heavy unused fields (#70).
		Cache: controller.CacheOptions(),
		Metrics: metricsserver.Options{
			BindAddress: metricsAddr,
			TLSOpts:     tlsOpts,
		},
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "infer.scclabs.dev",
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	recorder := mgr.GetEventRecorder("infersvc")
	var rolloutCoord rollout.Coordinator = rollout.NoopCoordinator{}
	if enableRolloutHTTP {
		rolloutCoord = &rollout.HTTPCoordinator{}
	}

	if err := (&controller.InferenceServiceReconciler{
		Client:                   mgr.GetClient(),
		APIReader:                mgr.GetAPIReader(),
		Scheme:                   mgr.GetScheme(),
		Recorder:                 recorder,
		MaxConcurrentReconciles:  maxConcurrentReconciles,
		DefaultPrometheusAddress: prometheusAddress,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "inferenceservice")
		os.Exit(1)
	}
	if err := (&controller.LoRABindingReconciler{
		Client:                  mgr.GetClient(),
		APIReader:               mgr.GetAPIReader(),
		Scheme:                  mgr.GetScheme(),
		MaxConcurrentReconciles: maxConcurrentReconciles,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "lorabinding")
		os.Exit(1)
	}
	if err := (&controller.RolloutChannelReconciler{
		Client:                  mgr.GetClient(),
		APIReader:               mgr.GetAPIReader(),
		Scheme:                  mgr.GetScheme(),
		Recorder:                recorder,
		Coordinator:             rolloutCoord,
		MaxConcurrentReconciles: maxConcurrentReconciles,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "rolloutchannel")
		os.Exit(1)
	}
	if err := (&controller.ModelRouteReconciler{
		Client:                  mgr.GetClient(),
		APIReader:               mgr.GetAPIReader(),
		Scheme:                  mgr.GetScheme(),
		Recorder:                recorder,
		MaxConcurrentReconciles: maxConcurrentReconciles,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "modelroute")
		os.Exit(1)
	}
	if err := (&controller.TokenRateLimitPolicyReconciler{
		Client:                  mgr.GetClient(),
		APIReader:               mgr.GetAPIReader(),
		Scheme:                  mgr.GetScheme(),
		MaxConcurrentReconciles: maxConcurrentReconciles,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "tokenratelimitpolicy")
		os.Exit(1)
	}

	if enableWebhooks {
		if err := ctrl.NewWebhookManagedBy(mgr, &v1.LoRABinding{}).
			WithValidator(&controller.LoRABindingValidator{Reader: mgr.GetAPIReader()}).
			Complete(); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "lorabinding")
			os.Exit(1)
		}
		if err := ctrl.NewWebhookManagedBy(mgr, &v1.InferenceService{}).
			WithDefaulter(&controller.InferenceServiceDefaulter{}).
			WithValidator(&controller.InferenceServiceValidator{}).
			Complete(); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "inferenceservice")
			os.Exit(1)
		}
		if err := ctrl.NewWebhookManagedBy(mgr, &v1.ModelRoute{}).
			WithValidator(&controller.ModelRouteValidator{}).
			Complete(); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "modelroute")
			os.Exit(1)
		}
		if err := ctrl.NewWebhookManagedBy(mgr, &v1.TokenRateLimitPolicy{}).
			WithValidator(&controller.TokenRateLimitPolicyValidator{}).
			Complete(); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "tokenratelimitpolicy")
			os.Exit(1)
		}
		if err := ctrl.NewWebhookManagedBy(mgr, &v1.RolloutChannel{}).
			WithValidator(&controller.RolloutChannelValidator{}).
			Complete(); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "rolloutchannel")
			os.Exit(1)
		}
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}
