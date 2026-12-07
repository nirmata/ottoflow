/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"testing"

	"github.com/GoogleCloudPlatform/kubectl-ai/gollm"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
	"github.com/nirmata/ottoflow/internal/agent"
	"github.com/nirmata/ottoflow/internal/agent/sandbox"
)

// keyCapturingLLM records the API key the executor hands the LLM client factory.
type keyCapturingLLM struct {
	scriptedLLM
	key *string
}

func (k keyCapturingLLM) NewClient(_ context.Context, _ string, opts ...gollm.Option) (gollm.Client, error) {
	var o gollm.ClientOptions
	for _, opt := range opts {
		opt(&o)
	}
	*k.key = o.APIKey
	return nil, errors.New("stop after the factory")
}

func TestStandaloneExecHandlerUsesResolvedLLMAPIKey(t *testing.T) {
	var key string
	h := &StandaloneExecHandler{newAgentExecutor: func(p agent.MCPClientProvider) agent.AgentExecutor {
		return agent.NewRoutingAgentExecutorFromExecutors(
			agent.NewMockAgentExecutor(), agent.NewDefaultAgentExecutorWithLLMFactory(p, keyCapturingLLM{key: &key}))
	}}
	body, _ := json.Marshal(ResolvedExecRequest{
		ExecRequest: ExecRequest{Prompt: "hi"},
		Agent: &ottoflowv1alpha1.Agent{
			ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: "team-a"},
			Spec:       ottoflowv1alpha1.AgentSpec{ModelProvider: "anthropic"},
		},
		LLMAPIKey: "ph:llm",
	})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/exec", bytes.NewReader(body)))
	if key != "ph:llm" {
		t.Errorf("LLM client got API key %q, want the placeholder", key)
	}
}

func TestLoadSandboxNamespaces(t *testing.T) {
	path := t.TempDir() + "/namespaces.yaml"
	// The shape the chart renders.
	cfg := `sameNameWorkspaces: true
workspaces:
  "team-a": "ws-a"
extraEgressHosts:
  "team-a":
  - host: "api.example.com"
    port: 443
    access: read-only
`
	if err := os.WriteFile(path, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := LoadSandboxNamespaces(path)
	if err != nil {
		t.Fatal(err)
	}
	if ws, _ := c.Workspace("team-a"); ws != "ws-a" || !c.SameNameWorkspaces ||
		!slices.Equal(c.Hosts("team-a"), []sandbox.Endpoint{{Host: "api.example.com", Port: 443, Access: sandbox.AccessReadOnly}}) {
		t.Errorf("config = %+v", c)
	}

	if err := os.WriteFile(path, []byte("workspaces:\n  team-a: bad--name\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadSandboxNamespaces(path); err == nil {
		t.Error("accepted an invalid workspace name")
	}
}

func TestExecClientSendsRunHeaders(t *testing.T) {
	var got http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		_ = json.NewEncoder(w).Encode(ExecResponse{Content: "ok"})
	}))
	defer srv.Close()
	testExecURLBase = srv.URL
	defer func() { testExecURLBase = "" }()

	run := &ottoflowv1alpha1.WorkflowRun{ObjectMeta: metav1.ObjectMeta{Name: "run-1", Namespace: "team-a"}}
	k8sClient := fake.NewClientBuilder().WithScheme(buildExecTestScheme()).Build()
	e, err := NewWorkflowExecutorWithAgentExecutor(k8sClient, nil, nil, nil, run, &execHTTPStub{}, false, 0, 5, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := e.executeAgentViaExecHTTP(withExecStep(context.Background(), "ask"), run, sandboxAgent("team-a"),
		&ottoflowv1alpha1.StepAgentRef{Name: "helper"}, "hi", nil, "svc", "ottoflow"); err != nil {
		t.Fatal(err)
	}
	if got.Get(HeaderWorkflowRunNamespace) != "team-a" || got.Get(HeaderWorkflowRunName) != "run-1" || got.Get(HeaderStep) != "ask" {
		t.Errorf("headers = %v", got)
	}
}
