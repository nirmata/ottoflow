/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package executor

import (
	"fmt"
	"os"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/yaml"

	"github.com/nirmata/ottoflow/internal/agent/sandbox"
)

// maxWorkspaceName is OpenShell's workspace name limit.
const maxWorkspaceName = 19

// SandboxNamespaces maps Kubernetes namespaces to sandbox workspaces and lists the extra hosts
// each namespace's sandboxes may reach. It is the file the chart renders for
// --sandbox-namespaces-config.
type SandboxNamespaces struct {
	SameNameWorkspaces bool                           `json:"sameNameWorkspaces"`
	Workspaces         map[string]string              `json:"workspaces"`
	ExtraEgressHosts   map[string][]SandboxEgressHost `json:"extraEgressHosts"`
}

// SandboxEgressHost is an extra host a namespace's sandboxes may reach with no credential.
type SandboxEgressHost struct {
	Host   string         `json:"host"`
	Port   uint32         `json:"port"`
	Access sandbox.Access `json:"access"`
}

// LoadSandboxNamespaces reads and validates the namespace config at path.
func LoadSandboxNamespaces(path string) (*SandboxNamespaces, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c SandboxNamespaces
	if err := yaml.UnmarshalStrict(b, &c); err != nil {
		return nil, fmt.Errorf("parsing %s: %w", path, err)
	}
	for ns, ws := range c.Workspaces {
		if !isWorkspaceName(ws) {
			return nil, fmt.Errorf("namespace %q maps to invalid workspace name %q", ns, ws)
		}
	}
	for ns, hosts := range c.ExtraEgressHosts {
		for i, h := range hosts {
			if h.Host == "" || h.Port == 0 {
				return nil, fmt.Errorf("extraEgressHosts %q entry %d needs a host and port", ns, i)
			}
			switch h.Access {
			case sandbox.AccessReadOnly, sandbox.AccessReadWrite, sandbox.AccessFull:
			default:
				return nil, fmt.Errorf("extraEgressHosts %q entry %d: invalid access %q", ns, i, h.Access)
			}
		}
	}
	return &c, nil
}

// Workspace returns the workspace mapped to namespace. Explicit entries take precedence; the
// same-name rule maps only namespaces that are valid workspace names.
func (c *SandboxNamespaces) Workspace(namespace string) (string, error) {
	if ws, ok := c.Workspaces[namespace]; ok {
		return ws, nil
	}
	if c.SameNameWorkspaces && isWorkspaceName(namespace) {
		return namespace, nil
	}
	if c.SameNameWorkspaces {
		return "", fmt.Errorf("namespace %q is not a valid workspace name (a DNS label of at most %d characters "+
			"with no \"--\") and has no explicit workspace entry", namespace, maxWorkspaceName)
	}
	return "", fmt.Errorf("namespace %q has no sandbox workspace mapping", namespace)
}

// Hosts returns the extra egress hosts configured for namespace.
func (c *SandboxNamespaces) Hosts(namespace string) []sandbox.Endpoint {
	hosts := c.ExtraEgressHosts[namespace]
	out := make([]sandbox.Endpoint, 0, len(hosts))
	for _, h := range hosts {
		out = append(out, sandbox.Endpoint{Host: h.Host, Port: h.Port, Access: h.Access})
	}
	return out
}

func isWorkspaceName(s string) bool {
	return len(s) <= maxWorkspaceName && !strings.Contains(s, "--") && len(validation.IsDNS1123Label(s)) == 0
}
