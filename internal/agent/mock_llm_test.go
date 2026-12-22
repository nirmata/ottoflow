/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package agent

import (
	"context"
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
)

func mockAgent() *ottoflowv1alpha1.Agent {
	return &ottoflowv1alpha1.Agent{
		ObjectMeta: metav1.ObjectMeta{Name: "m", Namespace: "default"},
		Spec:       ottoflowv1alpha1.AgentSpec{ModelProvider: providerMock},
	}
}

func TestMockProviderRefusedWhenOff(t *testing.T) {
	SetMockLLMEnabled(false)
	factory := &mockLLMClientFactory{client: &mockGollmClient{}}
	e := NewDefaultAgentExecutorWithLLMFactory(nil, factory)
	_, _, err := NewRoutingAgentExecutorFromExecutors(newNirmataUnavailableExecutor(), e).
		ExecuteAgent(context.Background(), mockAgent(), "hello", nil, "default")
	if !errors.Is(err, errMockLLMDisabled) {
		t.Fatalf("err = %v, want %v", err, errMockLLMDisabled)
	}
	if factory.called {
		t.Error("the LLM client factory ran for the mock provider")
	}
}

func TestMockProviderAnswersDeterministically(t *testing.T) {
	SetMockLLMEnabled(true)
	t.Cleanup(func() { SetMockLLMEnabled(false) })
	e := NewRoutingAgentExecutor(nil)

	text, usage, err := e.ExecuteAgent(context.Background(), mockAgent(), "hello", nil, "default")
	if err != nil {
		t.Fatal(err)
	}
	wantText, wantUsage := mockLLMAnswer("hello")
	if text != wantText || usage != wantUsage {
		t.Errorf("got %q %+v, want %q %+v", text, usage, wantText, wantUsage)
	}
	if usage.InputTokens != 5 || usage.OutputTokens != int64(len(text)) {
		t.Errorf("usage = %+v", usage)
	}

	again, _, err := e.ExecuteAgent(context.Background(), mockAgent(), "hello", nil, "default")
	if err != nil || again != text {
		t.Errorf("second answer = %q, %v; want %q", again, err, text)
	}
	other, _ := mockLLMAnswer("goodbye")
	if other == text {
		t.Errorf("different prompts got the same answer %q", text)
	}
}
