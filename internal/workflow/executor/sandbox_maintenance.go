/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package executor

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"golang.org/x/mod/semver"
	"k8s.io/klog/v2"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
	"github.com/nirmata/ottoflow/internal/metrics"
)

// The OpenShell releases this build supports: at least the minimum, below the next minor.
const (
	sandboxMinVersion   = "v0.1.10"
	sandboxVersionBelow = "v0.2.0"
)

// maintenanceTiming sets how often maintenance runs and how long one pass may take.
type maintenanceTiming struct {
	tick    time.Duration // between passes while sandbox mode is on
	recheck time.Duration // between passes while sandbox mode is off
	timeout time.Duration // bounds one pass, so a hung backend can't stall the loop
}

var defaultMaintenanceTiming = maintenanceTiming{
	tick:    5 * time.Minute,
	recheck: 15 * time.Second,
	timeout: 30 * time.Second,
}

// Start runs maintenance in the background until ctx ends: a pass now, then every 5 minutes
// while sandbox mode is on, or every 15 seconds while it is off.
func (d *SandboxDispatcher) Start(ctx context.Context) {
	go func() {
		for {
			wait := d.timing.tick
			if !d.maintain(ctx) {
				wait = d.timing.recheck
			}
			t := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				t.Stop()
				return
			case <-t.C:
			}
		}
	}()
}

// maintain checks the backend version and, while sandbox mode is on, reaps orphans. It reports
// whether sandbox mode is on.
func (d *SandboxDispatcher) maintain(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, d.timing.timeout)
	defer cancel()
	if !d.CheckVersion(ctx) {
		return false
	}
	d.Reap(ctx)
	return true
}

// CheckVersion turns sandbox mode on while the backend's version is in the supported range,
// and off when it is outside it. A failed read leaves the mode as it was, so a backend restart
// doesn't turn sandbox mode off. It reports whether sandbox mode is on.
func (d *SandboxDispatcher) CheckVersion(ctx context.Context) bool {
	v, err := d.versioner.Version(ctx)
	if err != nil {
		on := d.enabled.Load()
		klog.ErrorS(err, "Could not read the sandbox backend version; sandbox mode is unchanged", "on", on)
		if !on {
			d.mu.Lock()
			d.disabledReason = fmt.Sprintf("reading the sandbox backend version: %v", err)
			d.mu.Unlock()
		}
		return on
	}
	reason := ""
	if !supportedSandboxVersion(v) {
		reason = fmt.Sprintf("sandbox backend version %q is outside the supported range [%s, %s)",
			v, sandboxMinVersion, sandboxVersionBelow)
	}
	d.mu.Lock()
	d.disabledReason = reason
	d.mu.Unlock()
	was := d.enabled.Swap(reason == "")
	switch {
	case reason != "":
		klog.ErrorS(nil, "Sandbox mode is off", "reason", reason)
	case !was:
		klog.InfoS("Sandbox mode is on", "backendVersion", v)
	}
	return reason == ""
}

func supportedSandboxVersion(v string) bool {
	if !strings.HasPrefix(v, "v") {
		v = "v" + v
	}
	return semver.IsValid(v) && semver.Compare(v, sandboxMinVersion) >= 0 && semver.Compare(v, sandboxVersionBelow) < 0
}

// Reap cleans up orphans in every mapped workspace: the explicit entries, and under the
// same-name rule, the namespaces that hold Agents.
func (d *SandboxDispatcher) Reap(ctx context.Context) {
	workspaces, err := d.mappedWorkspaces(ctx)
	if err != nil {
		klog.ErrorS(err, "Sandbox reaper could not list workspaces")
	}
	for _, ws := range workspaces {
		orphans, err := d.backend.ListOrphans(ctx, ws)
		if err != nil {
			klog.ErrorS(err, "Sandbox reaper could not list orphans", "workspace", ws)
			continue
		}
		for _, h := range orphans {
			if err := d.backend.Cleanup(ctx, h); err != nil {
				klog.ErrorS(err, "Sandbox reaper cleanup failed", "handle", h.String())
				continue
			}
			metrics.SandboxOrphansReapedTotal.WithLabelValues(ws).Inc()
			klog.InfoS("Reaped orphaned sandbox objects", "handle", h.String())
		}
	}
}

func (d *SandboxDispatcher) mappedWorkspaces(ctx context.Context) ([]string, error) {
	var out []string
	for _, ws := range d.namespaces.Workspaces {
		out = append(out, ws)
	}
	var err error
	if d.namespaces.SameNameWorkspaces {
		var agents ottoflowv1alpha1.AgentList
		if err = d.k8sClient.List(ctx, &agents); err == nil {
			for _, a := range agents.Items {
				if ws, wsErr := d.namespaces.Workspace(a.Namespace); wsErr == nil {
					out = append(out, ws)
				}
			}
		}
	}
	slices.Sort(out)
	return slices.Compact(out), err
}
