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
	sandboxMinVersion      = "v0.1.10"
	sandboxVersionBelow    = "v0.2.0"
	sandboxMaintenanceTick = 5 * time.Minute
)

// Start checks the backend version and reaps orphans now, then every 5 minutes until ctx ends.
func (d *SandboxDispatcher) Start(ctx context.Context) {
	d.maintain(ctx)
	go func() {
		t := time.NewTicker(sandboxMaintenanceTick)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				d.maintain(ctx)
			}
		}
	}()
}

func (d *SandboxDispatcher) maintain(ctx context.Context) {
	d.CheckVersion(ctx)
	d.Reap(ctx)
}

// CheckVersion turns sandbox mode on while the backend's version is in the supported range,
// and off otherwise.
func (d *SandboxDispatcher) CheckVersion(ctx context.Context) {
	v, err := d.versioner.Version(ctx)
	reason := ""
	switch {
	case err != nil:
		reason = fmt.Sprintf("reading the sandbox backend version: %v", err)
	case !supportedSandboxVersion(v):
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
