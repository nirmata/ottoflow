/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"

	"github.com/GoogleCloudPlatform/kubectl-ai/gollm"
	"github.com/GoogleCloudPlatform/kubectl-ai/pkg/api"
	"github.com/GoogleCloudPlatform/kubectl-ai/pkg/mcp"
	mcpproto "github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
	"github.com/nirmata/ottoflow/internal/agent"
)

// scriptedLLM is a gollm client whose chat first calls the svc:echo tool, then answers with the
// tool's result as JSON and reports token usage.
type scriptedLLM struct{}

func (scriptedLLM) NewClient(context.Context, string, ...gollm.Option) (gollm.Client, error) {
	return scriptedLLM{}, nil
}
func (scriptedLLM) Close() error                                 { return nil }
func (scriptedLLM) StartChat(string, string) gollm.Chat          { return &scriptedChat{} }
func (scriptedLLM) SetResponseSchema(*gollm.Schema) error        { return nil }
func (scriptedLLM) ListModels(context.Context) ([]string, error) { return nil, nil }
func (scriptedLLM) GenerateCompletion(context.Context, *gollm.CompletionRequest) (gollm.CompletionResponse, error) {
	return nil, nil
}

type scriptedChat struct{ functions []string }

func (c *scriptedChat) Send(context.Context, ...any) (gollm.ChatResponse, error) { return nil, nil }
func (c *scriptedChat) IsRetryableError(error) bool                              { return false }
func (c *scriptedChat) Initialize([]*api.Message) error                          { return nil }
func (c *scriptedChat) SetFunctionDefinitions(defs []*gollm.FunctionDefinition) error {
	for _, d := range defs {
		c.functions = append(c.functions, d.Name)
	}
	return nil
}

func (c *scriptedChat) SendStreaming(_ context.Context, contents ...any) (gollm.ChatResponseIterator, error) {
	var resp gollm.ChatResponse
	if r, ok := contents[0].(gollm.FunctionCallResult); ok {
		resp = scriptedResponse{text: fmt.Sprintf(`{"answer":%q}`, r.Result["content"])}
	} else {
		if len(c.functions) != 1 || c.functions[0] != "svc:echo" {
			return nil, fmt.Errorf("registered tools = %v, want [svc:echo]", c.functions)
		}
		resp = scriptedResponse{calls: []gollm.FunctionCall{{ID: "1", Name: "svc:echo", Arguments: map[string]any{}}}}
	}
	return func(yield func(gollm.ChatResponse, error) bool) { yield(resp, nil) }, nil
}

type scriptedResponse struct {
	text  string
	calls []gollm.FunctionCall
}

func (r scriptedResponse) UsageMetadata() any {
	return map[string]interface{}{"input_tokens": 12, "output_tokens": 34}
}
func (r scriptedResponse) Candidates() []gollm.Candidate { return []gollm.Candidate{r} }
func (r scriptedResponse) String() string                { return r.text }
func (r scriptedResponse) Parts() []gollm.Part           { return []gollm.Part{r} }
func (r scriptedResponse) AsText() (string, bool)        { return r.text, r.text != "" }
func (r scriptedResponse) AsFunctionCalls() ([]gollm.FunctionCall, bool) {
	return r.calls, len(r.calls) > 0
}

var _ = Describe("StandaloneExecHandler", func() {
	const placeholder = "placeholder-mcp-token"

	var (
		handler *StandaloneExecHandler
		mcpURL  string
		authMu  sync.Mutex
		auths   []string
	)

	BeforeEach(func() {
		auths = nil
		ms := server.NewMCPServer("test", "1")
		ms.AddTool(mcpproto.NewTool("echo"), func(context.Context, mcpproto.CallToolRequest) (*mcpproto.CallToolResult, error) {
			return mcpproto.NewToolResultText("hello from mcp"), nil
		})
		h := server.NewStreamableHTTPServer(ms)
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			authMu.Lock()
			auths = append(auths, r.Header.Get("Authorization"))
			authMu.Unlock()
			h.ServeHTTP(w, r)
		}))
		DeferCleanup(ts.Close)
		mcpURL = ts.URL + "/mcp"

		// The Nirmata delegate is never reached for an openai Agent.
		handler = &StandaloneExecHandler{newAgentExecutor: func(p agent.MCPClientProvider) agent.AgentExecutor {
			return agent.NewRoutingAgentExecutorFromExecutors(
				agent.NewMockAgentExecutor(), agent.NewDefaultAgentExecutorWithLLMFactory(p, scriptedLLM{}))
		}}
	})

	resolvedRequest := func() ResolvedExecRequest {
		return ResolvedExecRequest{
			ExecRequest: ExecRequest{Prompt: "say hello"},
			Agent: &ottoflowv1alpha1.Agent{
				ObjectMeta: metav1.ObjectMeta{Name: "echo-agent", Namespace: "team-a"},
				Spec: ottoflowv1alpha1.AgentSpec{
					ModelProvider:    "openai",
					MCPTools:         []string{"svc:echo"},
					OutputExtraction: &ottoflowv1alpha1.OutputExtraction{Type: "json"},
				},
			},
			MCPServers: map[string]mcp.ClientConfig{
				"svc": {URL: mcpURL, Timeout: 5, Auth: &mcp.AuthConfig{Type: "bearer", Token: placeholder}},
			},
		}
	}

	It("runs the agent and its MCP tool from a resolved request with no cluster", func() {
		rr := doExecPOST(handler, "/api/exec", resolvedRequest(), nil)
		Expect(rr.Code).To(Equal(http.StatusOK), rr.Body.String())

		var resp ExecResponse
		Expect(json.NewDecoder(rr.Body).Decode(&resp)).To(Succeed())
		Expect(resp).To(Equal(ExecResponse{
			Content:          `{"answer":"hello from mcp"}`,
			ExtractedOutputs: map[string]interface{}{"answer": "hello from mcp"},
			InputTokens:      12,
			OutputTokens:     34,
		}))

		authMu.Lock()
		defer authMu.Unlock()
		Expect(auths).NotTo(BeEmpty())
		for _, a := range auths {
			Expect(a).To(Equal("Bearer " + placeholder))
		}
	})

	It("fails an MCP tool whose server has no resolved config", func() {
		req := resolvedRequest()
		req.MCPServers = nil
		rr := doExecPOST(handler, "/api/exec", req, nil)
		Expect(rr.Code).To(Equal(http.StatusInternalServerError))
		Expect(rr.Body.String()).To(ContainSubstring(`no resolved config for MCP server \"svc\"`))
	})

	It("rejects a request without an agent", func() {
		req := resolvedRequest()
		req.Agent = nil
		rr := doExecPOST(handler, "/api/exec", req, nil)
		Expect(rr.Code).To(Equal(http.StatusBadRequest))
	})

	It("rejects a non-POST request", func() {
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/exec", nil))
		Expect(rr.Code).To(Equal(http.StatusMethodNotAllowed))
	})
})
