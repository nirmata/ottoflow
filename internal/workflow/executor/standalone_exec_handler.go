/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package executor

import (
	"fmt"
	"net/http"
	"os"
	"regexp"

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

	if err := expandEnvRefs(&req, os.LookupEnv); err != nil {
		writeExecError(w, err.Error(), http.StatusBadRequest)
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

// envRef matches a whole credential value of the form sandbox.EnvRef returns.
var envRef = regexp.MustCompile(`^\$\{([A-Za-z_][A-Za-z0-9_]*)\}$`)

// expandEnvRefs replaces each credential value that is an environment reference with that
// variable, so a sandbox backend can hand the executor placeholders through its environment.
// A reference to an unset variable is an error.
func expandEnvRefs(req *ResolvedExecRequest, lookupEnv func(string) (string, bool)) error {
	expand := func(v *string) error {
		m := envRef.FindStringSubmatch(*v)
		if m == nil {
			return nil
		}
		val, ok := lookupEnv(m[1])
		if !ok {
			return fmt.Errorf("credential references environment variable %s, which is not set", m[1])
		}
		*v = val
		return nil
	}
	if err := expand(&req.LLMAPIKey); err != nil {
		return err
	}
	for k, v := range req.LLMEnv {
		if err := expand(&v); err != nil {
			return err
		}
		req.LLMEnv[k] = v
	}
	for name, cfg := range req.MCPServers {
		if a := cfg.Auth; a != nil {
			for _, f := range []*string{&a.Token, &a.ApiKey, &a.Password} {
				if err := expand(f); err != nil {
					return err
				}
			}
		}
		for k, v := range cfg.Headers {
			if err := expand(&v); err != nil {
				return err
			}
			cfg.Headers[k] = v
		}
		req.MCPServers[name] = cfg
	}
	return nil
}
