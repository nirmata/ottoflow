/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

const sandboxMetricPrefix = "ottoflow_agent_sandbox_"

var (
	// SandboxReadySeconds is the time from sandbox create to ready.
	SandboxReadySeconds = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    sandboxMetricPrefix + "ready_seconds",
			Help:    "Time from agent sandbox create to ready, in seconds",
			Buckets: []float64{1, 2.5, 5, 7.5, 10, 15, 30, 60, 120},
		},
		[]string{"namespace"},
	)

	// SandboxFailuresTotal counts failed sandbox dispatches by the stage that failed.
	SandboxFailuresTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: sandboxMetricPrefix + "failures_total",
			Help: "Total number of failed agent sandbox dispatches, by namespace and stage",
		},
		[]string{"namespace", "stage"},
	)

	// SandboxesActive is the number of sandboxes a dispatch holds, from create through cleanup.
	SandboxesActive = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: sandboxMetricPrefix + "active",
			Help: "Number of agent sandboxes in use, by namespace",
		},
		[]string{"namespace"},
	)

	// SandboxCallsWaiting is the number of calls waiting for a slot under the concurrency cap.
	SandboxCallsWaiting = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: sandboxMetricPrefix + "calls_waiting",
			Help: "Number of agent sandbox calls waiting on the per-namespace concurrency cap",
		},
		[]string{"namespace"},
	)

	// SandboxOrphansReapedTotal counts orphaned sandbox groups the reaper deleted.
	SandboxOrphansReapedTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: sandboxMetricPrefix + "orphans_reaped_total",
			Help: "Total number of orphaned agent sandbox groups (sandbox, providers, and profiles) reaped, by workspace",
		},
		[]string{"workspace"},
	)
)

// Registered on controller-runtime's registry, which the agent-executor serves on /metrics in
// sandbox mode.
func init() {
	ctrlmetrics.Registry.MustRegister(
		SandboxReadySeconds,
		SandboxFailuresTotal,
		SandboxesActive,
		SandboxCallsWaiting,
		SandboxOrphansReapedTotal,
	)
}
