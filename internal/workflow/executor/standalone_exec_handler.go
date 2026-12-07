/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package executor

import (
	"net/http"

	"k8s.io/klog/v2"

	"github.com/nirmata/ottoflow/internal/agent"
)

// StandaloneExecHandler handles POST /api/exec for the agent-executor's standalone mode. The
// body is a ResolvedExecRequest, so the handler needs no Kubernetes client: it runs the Agent
// in the request with MCP clients built from the request's resolved configs.
type StandaloneExecHandler struct {
	newAgentExecutor func(agent.MCPClientProvider) agent.AgentExecutor
}

// NewStandaloneExecHandler returns a handler that runs each request on a RoutingAgentExecutor,
// as service mode does.
func NewStandaloneExecHandler() *StandaloneExecHandler {
	return &StandaloneExecHandler{
		newAgentExecutor: func(p agent.MCPClientProvider) agent.AgentExecutor {
			return agent.NewRoutingAgentExecutor(p)
		},
	}
}

// ServeHTTP handles POST with a ResolvedExecRequest body and returns an ExecResponse.
func (h *StandaloneExecHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req ResolvedExecRequest
	if !decodeExecBody(w, r, &req) {
		return
	}
	if req.Agent == nil || req.Agent.Name == "" || req.Agent.Namespace == "" {
		writeExecError(w, "request must include agent with metadata.name and metadata.namespace", http.StatusBadRequest)
		return
	}

	mcpProvider := agent.NewResolvedMCPClientProvider(req.MCPServers)
	defer func() {
		if err := mcpProvider.Close(); err != nil {
			klog.V(2).InfoS("Failed to close MCP clients", "agent", req.Agent.Name, "error", err)
		}
	}()
	llmEnv := ParseLLMEnvHeader(r.Header.Get(XLLMEnvHeader))
	if len(req.LLMEnv) > 0 {
		llmEnv = req.LLMEnv
	}
	r = r.WithContext(agent.WithLLMAPIKey(r.Context(), req.LLMAPIKey))
	serveAgentExec(w, r, h.newAgentExecutor(mcpProvider), req.Agent, req.Agent.Namespace, req.ExecRequest, llmEnv)
}
