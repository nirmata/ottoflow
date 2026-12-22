/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

//+kubebuilder:object:root=true
//+kubebuilder:resource:shortName=agent
//+kubebuilder:subresource:status

// Agent is the Schema for the agents API
// Agent defines a reusable AI agent configuration for workflow steps
type Agent struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   AgentSpec   `json:"spec,omitempty"`
	Status AgentStatus `json:"status,omitempty"`
}

//+kubebuilder:object:root=true

// AgentList contains a list of Agent
type AgentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Agent `json:"items"`
}

// AgentSpec defines the desired state of Agent
type AgentSpec struct {
	// Prompt is the system prompt for the agent
	// This is a static prompt that defines the agent's role and base instructions
	// For dynamic content, use additionalPrompts in the workflow step's agentRef
	// +kubebuilder:validation:Required
	Prompt string `json:"prompt"`

	// ModelProvider is the LLM provider to use. This field is required.
	// Options: nirmata, openai, anthropic, azure-openai, google, gemini, local
	// azure-openai is accepted but not supported (no multi-turn tool use).
	// mock is for tests: it answers without calling an LLM, and the agent-executor refuses it
	// unless started with --enable-mock-llm.
	// +kubebuilder:validation:Enum=nirmata;openai;anthropic;azure-openai;google;gemini;local;mock
	// +kubebuilder:validation:Required
	ModelProvider string `json:"modelProvider"`

	// ModelName is the specific model to use (e.g., "gpt-4", "claude-3-opus")
	// Default depends on provider
	// +optional
	ModelName string `json:"modelName,omitempty"`

	// MCPTools is a list of MCP tools the agent can use
	// Each tool is specified as "server:tool" (e.g., "kubernetes-mcp:get-resource")
	// +optional
	MCPTools []string `json:"mcpTools,omitempty"`

	// OutputExtraction defines how to extract outputs from agent responses
	// +optional
	OutputExtraction *OutputExtraction `json:"outputExtraction,omitempty"`

	// Thinking sets the thinking type and effort sent with each LLM request.
	// Supported only for modelProvider anthropic; on another provider a non-empty one fails the run.
	// +optional
	Thinking *AgentThinking `json:"thinking,omitempty"`

	// ExecutionMode selects where the agent runs.
	// service runs it in the shared agent-executor Deployment.
	// sandbox runs each execution in an isolated sandbox. It needs the agent-executor's
	// sandbox mode; while that is off, admission rejects it and the agent run fails.
	// +kubebuilder:validation:Enum=service;sandbox
	// +kubebuilder:default=service
	// +optional
	ExecutionMode AgentExecutionMode `json:"executionMode,omitempty"`

	// ServiceAccount is the Kubernetes service account to use for agent execution
	// Used for RBAC and authentication
	// +optional
	ServiceAccount string `json:"serviceAccount,omitempty"`

	// ExecutorImage is a custom container image for agent execution
	// If not specified, uses the default executor image (ghcr.io/nirmata/ottoflow/agent-executor:latest)
	// +optional
	ExecutorImage string `json:"executorImage,omitempty"`

	// ServiceName is the name of the AgentExecutor Service
	// If not specified, uses default: ottoflow-agent-executor
	// +optional
	ServiceName string `json:"serviceName,omitempty"`

	// ServiceNamespace is the namespace of the AgentExecutor Service
	// Defaults to ottoflow
	// +optional
	ServiceNamespace string `json:"serviceNamespace,omitempty"`

	// Resources defines resource requests/limits for agent execution
	// Currently used for future sandbox mode
	// All steps using this agent use these resources
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`

	// Config contains provider-specific client options. The executor reads exactly
	// two keys (internal/agent/default_executor.go):
	//
	// - endpoint: accepted ONLY if the agent-executor operator has allowlisted its origin
	// via AGENT_LLM_ENDPOINT_ALLOWLIST (Helm: agentExecutor.llmEndpointAllowlist), and only
	// as an origin ("scheme://host[:port]"; a path, query, fragment or userinfo is rejected).
	// Otherwise any non-empty value fails the agent run, for every provider: the
	// agent-executor's LLM API keys are process-wide, so an endpoint the operator has not
	// approved must not receive them. Once accepted, it is passed to gollm as
	// ClientOptions.URL; with the pinned gollm it is honored by modelProvider
	// "azure-openai" (overrides AZURE_OPENAI_ENDPOINT; the endpoint must be https://);
	// "anthropic" honors it unless ANTHROPIC_BASE_URL is set on the process;
	// "openai" reads OPENAI_ENDPOINT/OPENAI_API_BASE from the process environment instead;
	// "local" uses LLAMACPP_HOST. "google" and "gemini" reject any endpoint, allowlisted or
	// not, because their client ignores it; set GOOGLE_GEMINI_BASE_URL on the agent-executor
	// process instead.
	// - skipVerifySSL: "true" is REJECTED for every provider and fails the agent run; "false"
	// is accepted. To reach an endpoint with a private CA, set SSL_CERT_FILE or SSL_CERT_DIR on
	// the agent-executor process (keeps TLS verification on); as a last resort, set
	// LLM_SKIP_VERIFY_SSL=true on that process, a process-wide setting not scoped to one Agent.
	//
	// API keys are NOT read from here; they come from the agent-executor process
	// environment (OPENAI_API_KEY, ANTHROPIC_API_KEY, GEMINI_API_KEY, AZURE_OPENAI_API_KEY).
	// +optional
	Config map[string]string `json:"config,omitempty"`
}

// OutputExtraction defines how to extract structured outputs from agent responses
type OutputExtraction struct {
	// Type is the extraction method
	// Options: json, regex, text
	// +kubebuilder:validation:Enum=json;regex;text
	// +kubebuilder:default=json
	// +optional
	Type string `json:"type,omitempty"`

	// Pattern is the extraction pattern
	// For json: JSONPath expression (e.g., "$.result.recommendations"). A pattern that
	//   matches nothing fails the step. Omit to return the whole JSON object.
	// For regex: Regular expression with capture groups
	// For text: unused - the full response is always returned. Use type regex to select
	//   a substring.
	// +optional
	Pattern string `json:"pattern,omitempty"`

	// Schema defines the expected output schema (for JSON extraction)
	// Stored as raw JSON bytes
	// +optional
	Schema []byte `json:"schema,omitempty"`
}

// AgentExecutionMode is where an Agent runs.
type AgentExecutionMode string

const (
	// AgentExecutionModeService runs the agent in the shared agent-executor Deployment.
	AgentExecutionModeService AgentExecutionMode = "service"
	// AgentExecutionModeSandbox runs each agent execution in an isolated sandbox.
	AgentExecutionModeSandbox AgentExecutionMode = "sandbox"
)

// AgentThinking holds the Anthropic thinking settings. Each field is sent as set and
// left off the request when unset, so the model's default applies. The Anthropic API
// decides which values a model accepts; a rejected value fails the agent run.
type AgentThinking struct {
	// Type is sent as the request's thinking.type. A model that thinks by default can
	// spend its whole max_tokens budget on thinking and return no text; on models that
	// accept it, disabled or between_tools turns up-front thinking off.
	// +kubebuilder:validation:Enum=adaptive;disabled;between_tools
	// +optional
	Type string `json:"type,omitempty"`

	// Effort is sent as the request's output_config.effort.
	// +kubebuilder:validation:Enum=low;medium;high;xhigh;max
	// +optional
	Effort string `json:"effort,omitempty"`
}

// IsSet reports whether t sets any field; nil or an empty block sends nothing.
func (t *AgentThinking) IsSet() bool { return t != nil && *t != AgentThinking{} }

// AgentStatus defines the observed state of Agent
type AgentStatus struct {
	// Phase represents the current phase of the Agent
	// +kubebuilder:validation:Enum=Ready;NotReady
	// +optional
	Phase AgentPhase `json:"phase,omitempty"`

	// Message provides additional information about the agent status
	// +optional
	Message string `json:"message,omitempty"`

	// LastChecked is when the agent configuration was last validated
	// +optional
	LastChecked *metav1.Time `json:"lastChecked,omitempty"`
}

// AgentPhase represents the phase of an Agent
// +kubebuilder:validation:Enum=Ready;NotReady
type AgentPhase string

const (
	// AgentPhaseReady indicates the agent is ready to use
	AgentPhaseReady AgentPhase = "Ready"

	// AgentPhaseNotReady indicates the agent is not ready
	AgentPhaseNotReady AgentPhase = "NotReady"
)

func init() {
	objectTypes = append(objectTypes,
		&Agent{}, &AgentList{},
		&MCPServer{}, &MCPServerList{},
		&StepTemplate{}, &StepTemplateList{},
	)
}
