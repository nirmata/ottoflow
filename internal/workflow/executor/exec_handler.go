/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package executor

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"

	authorizationv1 "k8s.io/api/authorization/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	authorizationv1client "k8s.io/client-go/kubernetes/typed/authorization/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
	"github.com/nirmata/ottoflow/internal/agent"
	"github.com/nirmata/ottoflow/internal/auth"
)

// agentUseVerb is the verb a caller needs on agents.ottoflow.nirmata.io in the Agent's namespace.
const agentUseVerb = "use"

// nirmataProvider is the model provider name for Nirmata-hosted LLMs.
const nirmataProvider = "nirmata"

// ExecHandler handles POST /api/exec/{namespace}/{agentName}.
//
// It handles POST /api/exec/{namespace}/{agentName} for internal Agent CRD execution.
// It does not use taskupdate.Manager and avoids O(N²) memory growth from accumulating task state.
type ExecHandler struct {
	agentExecutor *OttoFlowAgentExecutor
	sar           authorizationv1client.SubjectAccessReviewInterface
	// sandbox runs Agents with executionMode sandbox; nil while sandbox mode is off.
	sandbox *SandboxDispatcher
}

// NewExecHandler creates an ExecHandler backed by the given OttoFlowAgentExecutor. sar checks that
// the authenticated caller may use the requested Agent.
func NewExecHandler(
	agentExecutor *OttoFlowAgentExecutor, sar authorizationv1client.SubjectAccessReviewInterface,
) *ExecHandler {
	return &ExecHandler{agentExecutor: agentExecutor, sar: sar}
}

// WithSandbox returns h with sandbox mode on, dispatching sandbox Agents to d.
func (h *ExecHandler) WithSandbox(d *SandboxDispatcher) *ExecHandler {
	h.sandbox = d
	return h
}

// ServeHTTP handles POST /{namespace}/{agentName} (after /api/exec prefix is stripped).
func (h *ExecHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Parse /{namespace}/{agentName} from the (already stripped) path.
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		writeExecError(w, "path must be /{namespace}/{agentName}", http.StatusBadRequest)
		return
	}
	namespace, agentName := parts[0], parts[1]

	if code, err := h.authorizeAgentUse(r.Context(), namespace, agentName); err != nil {
		writeExecError(w, err.Error(), code)
		return
	}

	var req ExecRequest
	if !decodeExecBody(w, r, &req) {
		return
	}

	// Look up Agent CRD.
	agentCRD := &ottoflowv1alpha1.Agent{}
	if err := h.agentExecutor.k8sClient.Get(r.Context(), client.ObjectKey{Namespace: namespace, Name: agentName}, agentCRD); err != nil {
		writeExecError(w, fmt.Sprintf("agent %s/%s not found: %v", namespace, agentName, err), http.StatusNotFound)
		return
	}

	llmEnv := ParseLLMEnvHeader(r.Header.Get(XLLMEnvHeader))
	if agentCRD.Spec.ExecutionMode == ottoflowv1alpha1.AgentExecutionModeSandbox {
		if h.sandbox == nil {
			writeExecError(w, fmt.Sprintf("agent %s/%s: spec.executionMode %q needs the agent-executor's sandbox mode, which is off",
				namespace, agentName, ottoflowv1alpha1.AgentExecutionModeSandbox), http.StatusServiceUnavailable)
			return
		}
		h.sandbox.serve(w, r, agentCRD, req, llmEnv)
		return
	}
	serveAgentExec(w, r, h.agentExecutor.agentExecutor, agentCRD, namespace, req, llmEnv)
}

// decodeExecBody decodes the JSON request body into v, capped at 32 MiB to prevent memory
// exhaustion. On failure it writes the error response and returns false.
func decodeExecBody(w http.ResponseWriter, r *http.Request, v any) bool {
	const maxBodyBytes = 32 << 20
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		code := http.StatusBadRequest
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			code = http.StatusRequestEntityTooLarge
		}
		writeExecError(w, "invalid request body: "+err.Error(), code)
		return false
	}
	return true
}

// serveAgentExec runs agentCRD with exec and writes the ExecResponse. Service and standalone
// mode share it once each has the Agent in hand.
func serveAgentExec(
	w http.ResponseWriter,
	r *http.Request,
	exec agent.AgentExecutor,
	agentCRD *ottoflowv1alpha1.Agent,
	namespace string,
	req ExecRequest,
	llmEnv map[string]string,
) {
	// Validate LLM credentials for Nirmata provider.
	provider := agentCRD.Spec.ModelProvider
	if provider == "" {
		// Empty is retained only for backward compatibility with Agent objects
		// stored before modelProvider became required (CRD required is
		// enforced at admission, not retroactively).
		provider = nirmataProvider
	}
	if provider == nirmataProvider {
		token := ""
		if llmEnv != nil {
			token = llmEnv["NIRMATA_LLM_TOKEN"]
			if token == "" {
				token = llmEnv["NIRMATA_LLM_SERVICEACCOUNT_TOKEN"]
			}
			if token == "" {
				token = llmEnv["NIRMATA_LLM_APIKEY"]
			}
		}
		if token == "" {
			writeExecError(w, "Nirmata LLM credentials required: set NIRMATA_LLM_TOKEN (or NIRMATA_LLM_SERVICEACCOUNT_TOKEN / NIRMATA_LLM_APIKEY) in spec.execution.job.env for the workflow run", http.StatusBadRequest)
			return
		}
	}

	// Apply LLM env overrides to execution context.
	execCtx := r.Context()
	if len(llmEnv) > 0 {
		execCtx = agent.WithLLMEnvOverride(execCtx, llmEnv)
	}

	// Execute agent and extract outputs.
	response, tokenUsage, extractedOutputs, err := executeAndExtract(execCtx, exec, agentCRD, req.Prompt, req.Context, namespace)
	if err != nil {
		writeExecError(w, "agent execution failed: "+err.Error()+secretAccessHint(err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(ExecResponse{
		Content:          response,
		ExtractedOutputs: extractedOutputs,
		InputTokens:      tokenUsage.InputTokens,
		OutputTokens:     tokenUsage.OutputTokens,
	}); err != nil {
		klog.V(2).InfoS("Failed to encode exec response", "error", err)
	}
}

// authorizeAgentUse checks the caller may use the Agent in the Agent's namespace. The caller gate in
// the middleware is one grant in the release namespace, so it does not bound which namespace's
// Agents a caller names, and the agent executor reads the Agent with its own permissions.
func (h *ExecHandler) authorizeAgentUse(ctx context.Context, namespace, agentName string) (int, error) {
	caller, ok := auth.CallerFromContext(ctx)
	if !ok || caller.User == "" {
		return http.StatusUnauthorized, errors.New("no authenticated caller")
	}
	group := ottoflowv1alpha1.GroupVersion.Group
	sar := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
		User:   caller.User,
		Groups: caller.Groups,
		ResourceAttributes: &authorizationv1.ResourceAttributes{
			Namespace: namespace,
			Verb:      agentUseVerb,
			Group:     group,
			Resource:  "agents",
			Name:      agentName,
		},
	}}
	res, err := h.sar.Create(ctx, sar, metav1.CreateOptions{})
	if err != nil {
		klog.V(2).InfoS("SubjectAccessReview for agent use failed", "namespace", namespace, "agent", agentName, "error", err)
		return http.StatusInternalServerError, fmt.Errorf("permission check failed: %w", err)
	}
	if !res.Status.Allowed {
		return http.StatusForbidden, fmt.Errorf("%s may not use agents.%s %q in namespace %s: grant it %q on agents.%s "+
			"in that namespace", caller.User, group, agentName, namespace, agentUseVerb, group)
	}
	return 0, nil
}

// secretAccessHint names the Helm grant, but only for a denied Secret read.
func secretAccessHint(err error) string {
	var st apierrors.APIStatus
	if !errors.As(err, &st) || !apierrors.IsForbidden(err) {
		return ""
	}
	if d := st.Status().Details; d == nil || d.Kind != "secrets" || d.Group != "" {
		return ""
	}
	return ". To let the agent-executor read this Secret, set rbac.secretAccess.agentExecutor in the Helm values (a Secret in the install namespace needs a hand-written Role instead); see docs/user/rbac-secret-access.md"
}

// executeAndExtract calls ExecuteAgent then runs output extraction if configured.
// It is the shared implementation for the CLI local path and the HTTP exec handler.
func executeAndExtract(
	ctx context.Context,
	exec agent.AgentExecutor,
	agentCRD *ottoflowv1alpha1.Agent,
	prompt string,
	contextData map[string]interface{},
	namespace string,
) (string, agent.AgentTokenUsage, map[string]interface{}, error) {
	response, tokenUsage, err := exec.ExecuteAgent(ctx, agentCRD, prompt, contextData, namespace)
	if err != nil {
		return "", agent.AgentTokenUsage{}, nil, err
	}
	var outputs map[string]interface{}
	if agentCRD.Spec.OutputExtraction != nil {
		outputs, err = agent.NewDefaultOutputExtractor().Extract(response, agentCRD.Spec.OutputExtraction)
		if err != nil {
			klog.V(2).InfoS("Failed to extract outputs",
				"namespace", namespace, "agent", agentCRD.Name, "error", err)
		}
	}
	return response, tokenUsage, outputs, nil
}

// writeExecError writes an ExecErrorResponse with the given HTTP status code.
func writeExecError(w http.ResponseWriter, msg string, code int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(ExecErrorResponse{Error: msg})
}

// ParseLLMEnvHeader decodes the X-LLM-Env header (base64-encoded JSON map of
// string→string) and keeps only the keys in LLMEnvAllowlist. Returns nil when
// the header is absent or malformed.
func ParseLLMEnvHeader(header string) map[string]string {
	if header == "" {
		return nil
	}
	decoded, err := base64.StdEncoding.DecodeString(header)
	if err != nil {
		klog.V(4).InfoS("Invalid X-LLM-Env header (base64)", "error", err)
		return nil
	}
	var m map[string]string
	if err := json.Unmarshal(decoded, &m); err != nil {
		klog.V(4).InfoS("Invalid X-LLM-Env header (JSON)", "error", err)
		return nil
	}
	n := len(m)
	maps.DeleteFunc(m, func(k, _ string) bool { return !slices.Contains(LLMEnvAllowlist, k) })
	if dropped := n - len(m); dropped > 0 {
		klog.V(2).InfoS("Dropped X-LLM-Env keys not in LLMEnvAllowlist", "count", dropped)
	}
	return m
}
