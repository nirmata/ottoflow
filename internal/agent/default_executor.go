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
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/GoogleCloudPlatform/kubectl-ai/gollm"
	"github.com/GoogleCloudPlatform/kubectl-ai/pkg/tools"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"k8s.io/klog/v2"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
	"github.com/nirmata/ottoflow/internal/agent/toolloop"
	"github.com/nirmata/ottoflow/internal/tracing"
)

// DefaultAgentExecutor implements AgentExecutor using only public dependencies:
// kubectl-ai's gollm client and the ported tool-calling loop in internal/agent/toolloop.
// It has no private dependencies and supports every ModelProvider except
// "nirmata", which is served only by the enterprise plugin — see RoutingAgentExecutor
// for how the two are combined.
type DefaultAgentExecutor struct {
	mcpProvider MCPClientProvider
	llmFactory  LLMClientFactory // optional; when set, used instead of gollm.NewClient (for tests)

	keyFilePermWarn sync.Once
}

// llmCredentialsDir is where the chart mounts agentExecutor.llmCredentialsSecret. Each key is a
// file named after the provider's API-key environment variable, re-read for every client, so a
// rotated Secret takes effect without a restart. llmCredentialsDir and warnLLMKeyFile are
// variables so tests can point at a temp dir and count warnings.
var (
	llmCredentialsDir = "/etc/ottoflow/llm-credentials"
	warnLLMKeyFile    = func(path string, err error) {
		klog.ErrorS(err, "LLM API key file is not readable; falling back to the environment", "path", path)
	}
)

// readLLMKeyFile returns the key mounted for providerID, or "" to leave the key to the
// provider's environment variable (no file, blank file, or a file this process may not read).
// Any other read error is returned, so a broken mount is not mistaken for a missing key.
func (e *DefaultAgentExecutor) readLLMKeyFile(providerID string) (string, error) {
	name := gollm.APIKeyEnvVar(providerID)
	if name == "" {
		return "", nil
	}
	path := filepath.Join(llmCredentialsDir, name)
	b, err := os.ReadFile(path)
	switch {
	case err == nil:
		return strings.TrimSpace(string(b)), nil
	case errors.Is(err, fs.ErrNotExist):
		return "", nil
	case errors.Is(err, fs.ErrPermission):
		e.keyFilePermWarn.Do(func() { warnLLMKeyFile(path, err) })
		return "", nil
	default:
		return "", fmt.Errorf("reading LLM API key file %s: %w", path, err)
	}
}

// NewDefaultAgentExecutor creates a new DefaultAgentExecutor.
// If mcpProvider is non-nil, agents with Spec.MCPTools will get those tools registered for LLM execution.
func NewDefaultAgentExecutor(mcpProvider MCPClientProvider) *DefaultAgentExecutor {
	return &DefaultAgentExecutor{mcpProvider: mcpProvider}
}

// NewDefaultAgentExecutorWithLLMFactory creates a DefaultAgentExecutor with an optional LLM client factory (for tests).
// When llmFactory is non-nil, it is used instead of gollm.NewClient so tests can inject a mock LLM.
func NewDefaultAgentExecutorWithLLMFactory(mcpProvider MCPClientProvider, llmFactory LLMClientFactory) *DefaultAgentExecutor {
	return &DefaultAgentExecutor{mcpProvider: mcpProvider, llmFactory: llmFactory}
}

// ExecuteAgent executes an agent step against a public gollm provider.
// namespace is used for MCP server/tool lookup when the agent has Spec.MCPTools configured.
func (e *DefaultAgentExecutor) ExecuteAgent(ctx context.Context, agentCRD *ottoflowv1alpha1.Agent, prompt string, workflowContext map[string]interface{}, namespace string) (string, AgentTokenUsage, error) {
	klog.V(2).InfoS("Executing agent step", "agent", agentCRD.Name, "provider", agentCRD.Spec.ModelProvider)

	provider := agentCRD.Spec.ModelProvider

	llmClient, err := e.createLLMClient(ctx, agentCRD)
	if err != nil {
		klog.ErrorS(err, "Failed to create LLM client", "agent", agentCRD.Name, "provider", provider)
		return "", AgentTokenUsage{}, fmt.Errorf("failed to create LLM client: %w", err)
	}

	model := agentCRD.Spec.ModelName
	if model == "" {
		model = e.getDefaultModel(provider)
	}
	klog.V(4).InfoS("Using model", "agent", agentCRD.Name, "model", model)

	toolset := map[string]tools.Tool{}
	if len(agentCRD.Spec.MCPTools) > 0 && e.mcpProvider != nil {
		sessionTools, err := buildSessionToolsFromMCP(ctx, agentCRD.Spec.MCPTools, namespace, e.mcpProvider)
		if err != nil {
			klog.ErrorS(err, "Failed to build MCP session tools", "agent", agentCRD.Name)
			return "", AgentTokenUsage{}, fmt.Errorf("building MCP session tools: %w", err)
		}
		if len(sessionTools) > 0 {
			toolset = sessionTools
			klog.V(3).InfoS("Registered MCP tools for agent", "agent", agentCRD.Name, "toolCount", len(sessionTools))
		}
	}

	// prompt doubles as both the system prompt (StartChat) and the first user
	// message (toolloop.Run), matching the Nirmata-backed executor's behavior.
	chat := llmClient.StartChat(prompt, model)
	functionDefinitions := make([]*gollm.FunctionDefinition, 0, len(toolset))
	for _, tool := range toolset {
		functionDefinitions = append(functionDefinitions, tool.FunctionDefinition())
	}
	if err := chat.SetFunctionDefinitions(functionDefinitions); err != nil {
		return "", AgentTokenUsage{}, fmt.Errorf("setting function definitions: %w", err)
	}

	// chat span: one per LLM call, child of invoke_agent (started in agent_executor.go).
	klog.V(3).InfoS("Streaming agent conversation", "agent", agentCRD.Name)
	chatCtx, chatSpan := otel.Tracer("ottoflow").Start(ctx, "chat",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("gen_ai.operation.name", "chat"),
			attribute.String("gen_ai.system", provider),
			attribute.String("gen_ai.request.model", model),
		))
	response, lastUsage, err := toolloop.Run(chatCtx, chat, []any{prompt}, toolset, toolloop.Options{})
	if err != nil {
		chatSpan.SetStatus(codes.Error, err.Error())
		chatSpan.End()
		klog.ErrorS(err, "Agent execution failed", "agent", agentCRD.Name)
		return "", AgentTokenUsage{}, fmt.Errorf("agent execution failed: %s: %w", condenseLLMError(err), err)
	}
	inTokens, outTokens := usageTokenCounts(lastUsage)
	if inTokens > 0 || outTokens > 0 {
		chatSpan.SetAttributes(
			tracing.GenAIUsageInputTokens.Int64(inTokens),
			tracing.GenAIUsageOutputTokens.Int64(outTokens),
		)
	}
	chatSpan.SetStatus(codes.Ok, "")
	chatSpan.End()

	klog.V(2).InfoS("Agent execution completed", "agent", agentCRD.Name, "responseLength", len(response))
	return response, AgentTokenUsage{InputTokens: inTokens, OutputTokens: outTokens}, nil
}

// createLLMClient creates an LLM client based on the provider.
func (e *DefaultAgentExecutor) createLLMClient(ctx context.Context, agentCRD *ottoflowv1alpha1.Agent) (gollm.Client, error) {
	provider := agentCRD.Spec.ModelProvider
	if provider == providerMock {
		return newMockLLMClient()
	}

	providerID := e.mapProviderToID(provider)
	if providerID == "" {
		klog.ErrorS(nil, "Unknown provider", "provider", provider)
		return nil, fmt.Errorf("unknown provider: %s", provider)
	}

	klog.V(4).InfoS("Creating LLM client", "provider", provider, "providerID", providerID)

	// spec.config is tenant-authored, while the provider credentials the client attaches come
	// from this process's mounted key file or environment and are shared by every Agent it
	// serves. So a tenant may name an endpoint only on an origin the operator allowlisted, and
	// may not turn off TLS verification. Both checks run before any client exists.
	var opts []gollm.Option
	if endpoint := agentCRD.Spec.Config["endpoint"]; endpoint != "" {
		// gollm's gemini client never reads ClientOptions.URL.
		if provider == providerGoogle || provider == providerGemini {
			return nil, fmt.Errorf("agent endpoint rejected: spec.config.endpoint (%q) is not permitted for "+
				"provider %s: %s", endpoint, provider,
				fmt.Sprintf("spec.config.endpoint and %s have no effect for this provider — set "+
					"GOOGLE_GEMINI_BASE_URL in the agent-executor process environment instead (Helm: "+
					"agentExecutor.env)", AgentLLMEndpointAllowlistEnv))
		}
		parsed, err := allowedLLMEndpoint(endpoint)
		if err != nil {
			return nil, fmt.Errorf("agent endpoint rejected: spec.config.endpoint (%q) is not permitted for "+
				"provider %s: %w. Ask the operator to add its origin to %s (Helm: "+
				"agentExecutor.llmEndpointAllowlist); listing an origin authorises it to receive the "+
				"agent-executor's shared LLM credential", endpoint, provider, err, AgentLLMEndpointAllowlistEnv)
		}
		// gollm's azure client rewrites the endpoint scheme to https after this check, so an
		// allowlisted http origin would send the credential to an https origin nobody listed.
		if provider == providerAzureOpenAI && parsed.Scheme != "https" {
			return nil, fmt.Errorf("agent endpoint rejected: spec.config.endpoint (%q) is not permitted for "+
				"provider %s: azure-openai rewrites the endpoint scheme to https, so only an https:// "+
				"endpoint can match what the operator allowlisted", endpoint, provider)
		}
		// gollm's llamacpp client (which backs modelProvider: local) reads its base URL
		// from the LLAMACPP_HOST environment variable and never consults
		// ClientOptions.URL, so spec.config.endpoint has no effect there. Say so rather
		// than silently connecting to llama.cpp's default port.
		if provider == providerLocal {
			klog.InfoS("spec.config.endpoint is ignored for modelProvider: local; "+
				"the llama.cpp client reads LLAMACPP_HOST instead. Set that environment "+
				"variable on the process to target a different server.",
				"agent", agentCRD.Name, "endpoint", endpoint,
				"llamacppHost", os.Getenv("LLAMACPP_HOST"))
		}
		opts = append(opts, func(co *gollm.ClientOptions) { co.URL = parsed })
	}
	if agentCRD.Spec.Config["skipVerifySSL"] == "true" {
		return nil, fmt.Errorf("agent config rejected: spec.config.skipVerifySSL is no longer honored "+
			"(provider %q): the agent-executor's LLM credential is shared process-wide, so an Agent may "+
			"not turn off TLS verification for requests carrying it. Preferred: mount the endpoint's CA "+
			"bundle and set SSL_CERT_FILE or SSL_CERT_DIR on the agent-executor, which keeps TLS "+
			"verification on. Fallback: set LLM_SKIP_VERIFY_SSL=true on the agent-executor process, a "+
			"process-wide setting not scoped to this Agent. In CLI local mode, set the same variable in "+
			"your shell", provider)
	}
	if t := agentCRD.Spec.Thinking; t != nil {
		// gollm leaves an empty value off the request.
		opts = append(opts, gollm.WithAnthropicThinkingType(t.Type), gollm.WithAnthropicEffort(t.Effort))
	}

	// Read after the endpoint checks: a refused endpoint never touches the key file.
	apiKey := llmAPIKeyFromContext(ctx)
	var err error
	if apiKey == "" {
		if apiKey, err = e.readLLMKeyFile(providerID); err != nil {
			return nil, err
		}
	}
	if apiKey != "" {
		opts = append(opts, gollm.WithAPIKey(apiKey))
	}

	var client gollm.Client
	if e.llmFactory != nil {
		client, err = e.llmFactory.NewClient(ctx, providerID, opts...)
	} else {
		client, err = gollm.NewClient(ctx, providerID, opts...)
	}
	if err != nil {
		klog.ErrorS(err, "Failed to create LLM client", "provider", provider, "providerID", providerID)
		return nil, fmt.Errorf("failed to create LLM client for provider %s: %w", provider, err)
	}

	klog.V(4).InfoS("LLM client created successfully", "provider", provider)
	return client, nil
}

// mapProviderToID maps OttoFlow provider names to gollm provider IDs, using only
// IDs that are registered in gollm's provider registry (openai, anthropic,
// azopenai, gemini, vertexai, bedrock, grok, llamacpp).
func (e *DefaultAgentExecutor) mapProviderToID(provider string) string {
	switch provider {
	case providerOpenAI:
		return providerOpenAI
	case providerAnthropic:
		return providerAnthropic
	case providerAzureOpenAI:
		return "azopenai"
	case providerGoogle, providerGemini:
		return providerGemini
	case providerLocal:
		return "llamacpp"
	default:
		// Includes "nirmata" and "": DefaultAgentExecutor never handles those in
		// practice, since RoutingAgentExecutor routes them to the Nirmata delegate.
		return ""
	}
}

// getDefaultModel returns the default model for a provider. It has no Nirmata
// fallback; the "nirmata" provider is handled by the enterprise plugin.
func (e *DefaultAgentExecutor) getDefaultModel(provider string) string {
	switch provider {
	case providerOpenAI:
		return "gpt-4o"
	case providerAnthropic:
		return "claude-opus-5"
	case providerAzureOpenAI:
		return "gpt-4o"
	case providerGoogle, providerGemini:
		return "gemini-3.6-flash"
	default:
		return ""
	}
}
