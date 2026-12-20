/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package webhook

import (
	"context"
	"fmt"
	"sort"

	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
)

// agentConfigKeysReadByDefaultExecutor lists the spec.config keys the built-in
// DefaultAgentExecutor recognises (see internal/agent/default_executor.go). endpoint and
// skipVerifySSL="true" get their own warnings below: the executor refuses them unless the
// operator's endpoint allowlist admits the endpoint, and that allowlist lives in the
// agent-executor process, not in this webhook, so the webhook can only warn.
//
// Unrecognised keys are reported as warnings, never errors: spec.config is a free-form
// map and an alternative AgentExecutor implementation may legitimately read keys this
// build knows nothing about. The warning exists to catch typos and keys the CRD
// doc-comment advertises but no executor in this build reads.
var agentConfigKeysReadByDefaultExecutor = map[string]struct{}{
	"endpoint":      {},
	"skipVerifySSL": {},
}

// AgentValidator validates Agent resources.
type AgentValidator struct{}

func (v *AgentValidator) ValidateCreate(ctx context.Context, a *ottoflowv1alpha1.Agent) (admission.Warnings, error) {
	return validateAgentConfig(a), validateAgentExecutionMode(a)
}
func (v *AgentValidator) ValidateUpdate(ctx context.Context, oldA, a *ottoflowv1alpha1.Agent) (admission.Warnings, error) {
	return validateAgentConfig(a), validateAgentExecutionMode(a)
}

// validateAgentExecutionMode rejects executionMode sandbox, which no backend implements yet,
// so an Agent that asks for isolation never runs without it.
func validateAgentExecutionMode(a *ottoflowv1alpha1.Agent) error {
	if a != nil && a.Spec.ExecutionMode == ottoflowv1alpha1.AgentExecutionModeSandbox {
		return fmt.Errorf("spec.executionMode %q is not supported yet; use %q or remove the field",
			ottoflowv1alpha1.AgentExecutionModeSandbox, ottoflowv1alpha1.AgentExecutionModeService)
	}
	return nil
}

// validateAgentConfig warns about an unsupported modelProvider, a non-empty spec.thinking on a
// provider other than anthropic, spec.config keys no executor in this build reads, and about
// malformed values for keys that are read.
func validateAgentConfig(a *ottoflowv1alpha1.Agent) admission.Warnings {
	if a == nil {
		return nil
	}

	var unknown []string
	var warnings admission.Warnings
	if a.Spec.ModelProvider == "azure-openai" {
		warnings = append(warnings, "spec.modelProvider azure-openai is not supported: "+
			"the Azure OpenAI client in this build does not keep the model's tool calls and replies in the conversation history (single-turn prompts may still work)")
	}
	if a.Spec.Thinking.IsSet() && a.Spec.ModelProvider != "anthropic" {
		warnings = append(warnings, fmt.Sprintf("spec.thinking is supported only for modelProvider anthropic: "+
			"the agent run will FAIL for modelProvider %q", a.Spec.ModelProvider))
	}

	for k, val := range a.Spec.Config {
		if _, ok := agentConfigKeysReadByDefaultExecutor[k]; !ok {
			unknown = append(unknown, k)
			continue
		}
		switch {
		case k == "skipVerifySSL" && val == "true":
			warnings = append(warnings, "spec.config.skipVerifySSL=\"true\" is no longer honored: the agent run "+
				"will FAIL. To reach an endpoint with a private CA, set SSL_CERT_FILE or SSL_CERT_DIR on the "+
				"agent-executor, which keeps TLS verification on.")
		case k == "skipVerifySSL" && val != "false":
			warnings = append(warnings, fmt.Sprintf(
				"spec.config.skipVerifySSL must be \"true\" or \"false\"; got %q, which is treated as false", val))
		case k == "endpoint" && val != "":
			warnings = append(warnings, "spec.config.endpoint is honored only for providers that read it (anthropic, azure-openai), "+
				"and only if it is origin-only (no path, query or fragment) and the agent-executor operator "+
				"has allowlisted its origin (AGENT_LLM_ENDPOINT_ALLOWLIST / Helm "+
				"agentExecutor.llmEndpointAllowlist). Otherwise the agent run will FAIL. "+
				"google, gemini and nirmata always FAIL when it is set; openai and local FAIL unless its origin is allowlisted, and ignore it once accepted.")
		}
	}

	if len(unknown) > 0 {
		sort.Strings(unknown)
		warnings = append(warnings, fmt.Sprintf(
			"spec.config keys %v are not read by the built-in agent executor (it reads only endpoint, skipVerifySSL); "+
				"they will be ignored unless a custom executor consumes them", unknown))
	}
	return warnings
}
func (v *AgentValidator) ValidateDelete(ctx context.Context, a *ottoflowv1alpha1.Agent) (admission.Warnings, error) {
	return nil, nil
}

// MCPServerValidator validates MCPServer resources.
type MCPServerValidator struct {
	// SecretRefAllowedNamespaces is the controller's --secret-ref-allowed-namespaces.
	SecretRefAllowedNamespaces map[string]struct{}
}

func (v *MCPServerValidator) ValidateCreate(ctx context.Context, m *ottoflowv1alpha1.MCPServer) (admission.Warnings, error) {
	return v.secretRefWarnings(m), nil
}
func (v *MCPServerValidator) ValidateUpdate(ctx context.Context, oldM, m *ottoflowv1alpha1.MCPServer) (admission.Warnings, error) {
	return v.secretRefWarnings(m), nil
}

// secretRefWarnings warns about an auth Secret reference to another namespace that is not in
// --secret-ref-allowed-namespaces. The controller (at run start) and the agent-executor (where it
// reads the Secret) allow a Secret only in the run's namespace or an allowlisted one, so such a
// reference works only for a run in the Secret's namespace. That case is valid, so this warns
// and never rejects.
func (v *MCPServerValidator) secretRefWarnings(m *ottoflowv1alpha1.MCPServer) admission.Warnings {
	if m == nil || m.Spec.Auth == nil {
		return nil
	}
	type ref struct{ field, namespace string }
	var refs []ref
	if r := m.Spec.Auth.SecretRef; r != nil {
		refs = append(refs, ref{"spec.auth.secretRef", r.Namespace})
	}
	if o := m.Spec.Auth.OAuth2; o != nil {
		if r := o.ClientCredentialsRef; r != nil {
			refs = append(refs, ref{"spec.auth.oauth2.clientCredentialsRef", r.Namespace})
		}
		if r := o.ClientSecretRef; r != nil {
			refs = append(refs, ref{"spec.auth.oauth2.clientSecretRef", r.Namespace})
		}
	}
	var warnings admission.Warnings
	for _, r := range refs {
		if r.namespace == "" || r.namespace == m.Namespace {
			continue
		}
		if _, ok := v.SecretRefAllowedNamespaces[r.namespace]; ok {
			continue
		}
		warnings = append(warnings, fmt.Sprintf("%s.namespace %q is not this MCPServer's namespace and is not in "+
			"--secret-ref-allowed-namespaces: an agentRef step can use this Secret only from a WorkflowRun in namespace %q",
			r.field, r.namespace, r.namespace))
	}
	return warnings
}
func (v *MCPServerValidator) ValidateDelete(ctx context.Context, m *ottoflowv1alpha1.MCPServer) (admission.Warnings, error) {
	return nil, nil
}
