/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package agent

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/GoogleCloudPlatform/kubectl-ai/pkg/mcp"
)

// ResolvedMCPClientProvider serves MCP clients built from client configs that a caller has
// already resolved, keyed by MCPServer name, so it reads nothing from a cluster. It ignores the
// namespace because the caller resolved each server in the Agent's namespace.
type ResolvedMCPClientProvider struct {
	configs map[string]mcp.ClientConfig

	mu      sync.Mutex
	clients map[string]MCPClient
}

// NewResolvedMCPClientProvider returns a provider for the given configs.
func NewResolvedMCPClientProvider(configs map[string]mcp.ClientConfig) *ResolvedMCPClientProvider {
	return &ResolvedMCPClientProvider{configs: configs, clients: map[string]MCPClient{}}
}

// GetClient returns the client for serverName, building it on first use.
func (p *ResolvedMCPClientProvider) GetClient(_ context.Context, serverName string, _ string) (MCPClient, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if c, ok := p.clients[serverName]; ok {
		return c, nil
	}
	cfg, ok := p.configs[serverName]
	if !ok {
		return nil, fmt.Errorf("no resolved config for MCP server %q", serverName)
	}
	cfg.Name = serverName
	// Same connect timeout as the cluster path: the MCPServer's spec.timeout, else 90 seconds.
	connectionTimeout := 90 * time.Second
	if cfg.Timeout > 0 {
		connectionTimeout = time.Duration(cfg.Timeout) * time.Second
	}
	c := &realMCPClient{serverName: serverName, client: mcp.NewClient(cfg), connectionTimeout: connectionTimeout}
	p.clients[serverName] = c
	return c, nil
}

// Close closes every client the provider built.
func (p *ResolvedMCPClientProvider) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	var errs []error
	for _, c := range p.clients {
		if err := c.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	p.clients = map[string]MCPClient{}
	return errors.Join(errs...)
}
