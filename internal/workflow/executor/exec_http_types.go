/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package executor

import (
	"github.com/GoogleCloudPlatform/kubectl-ai/pkg/mcp"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
)

// ExecRequest is the JSON body sent by the workflow runner to
// POST /api/exec/{namespace}/{agentName}.
type ExecRequest struct {
	Prompt  string                 `json:"prompt"`
	Context map[string]interface{} `json:"context,omitempty"`
}

// ExecResponse is the JSON body returned on a successful execution.
type ExecResponse struct {
	Content          string                 `json:"content"`
	ExtractedOutputs map[string]interface{} `json:"extractedOutputs,omitempty"`
	InputTokens      int64                  `json:"inputTokens,omitempty"`
	OutputTokens     int64                  `json:"outputTokens,omitempty"`
}

// ExecErrorResponse is the JSON body returned on a failed execution (HTTP 4xx/5xx).
type ExecErrorResponse struct {
	Error string `json:"error"`
}

// ResolvedExecRequest is the JSON body the standalone agent-executor accepts on POST /api/exec.
// It carries everything that service mode reads from the cluster: the Agent, and a resolved MCP
// client config for each MCPServer the Agent's mcpTools name, keyed by server name. Credentials
// in it may be opaque placeholders that something outside the executor swaps for real values.
type ResolvedExecRequest struct {
	ExecRequest
	Agent      *ottoflowv1alpha1.Agent     `json:"agent"`
	MCPServers map[string]mcp.ClientConfig `json:"mcpServers,omitempty"`
	// LLMAPIKey is the API key the LLM client uses instead of the executor's key file.
	LLMAPIKey string `json:"llmApiKey,omitempty"`
	// LLMEnv takes the place of the X-LLM-Env header, which the sandbox request doesn't carry.
	LLMEnv map[string]string `json:"llmEnv,omitempty"`
}
