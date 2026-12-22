/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package agent

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/GoogleCloudPlatform/kubectl-ai/gollm"
	"github.com/GoogleCloudPlatform/kubectl-ai/pkg/api"
)

// providerMock is a test-only provider that answers without any network call. It is refused
// unless the process turned it on with SetMockLLMEnabled.
const providerMock = "mock"

var mockLLMEnabled atomic.Bool

// SetMockLLMEnabled turns the test-only mock model provider on or off for this process.
func SetMockLLMEnabled(on bool) { mockLLMEnabled.Store(on) }

var errMockLLMDisabled = errors.New("modelProvider mock is for tests only and is off; " +
	"start the agent-executor with --enable-mock-llm to use it")

func newMockLLMClient() (gollm.Client, error) {
	if !mockLLMEnabled.Load() {
		return nil, errMockLLMDisabled
	}
	return mockLLMClient{}, nil
}

// mockLLMAnswer returns the text and token usage the mock provider answers prompt with.
func mockLLMAnswer(prompt string) (string, AgentTokenUsage) {
	sum := sha256.Sum256([]byte(prompt))
	text := fmt.Sprintf("mock response %x", sum[:6])
	return text, AgentTokenUsage{InputTokens: int64(len(prompt)), OutputTokens: int64(len(text))}
}

type mockLLMClient struct{}

func (mockLLMClient) Close() error { return nil }

func (mockLLMClient) StartChat(_, _ string) gollm.Chat { return &mockLLMChat{} }

func (mockLLMClient) GenerateCompletion(context.Context, *gollm.CompletionRequest) (gollm.CompletionResponse, error) {
	return nil, errors.New("mock provider: completions are not supported")
}

func (mockLLMClient) SetResponseSchema(*gollm.Schema) error { return nil }

func (mockLLMClient) ListModels(context.Context) ([]string, error) {
	return []string{providerMock}, nil
}

// mockLLMChat answers every message with mockLLMAnswer of its text parts and never calls a
// tool, so the tool loop ends after one turn.
type mockLLMChat struct{}

func (*mockLLMChat) Send(_ context.Context, contents ...any) (gollm.ChatResponse, error) {
	return newMockLLMResponse(contents), nil
}

func (*mockLLMChat) SendStreaming(_ context.Context, contents ...any) (gollm.ChatResponseIterator, error) {
	resp := newMockLLMResponse(contents)
	return func(yield func(gollm.ChatResponse, error) bool) { yield(resp, nil) }, nil
}

func (*mockLLMChat) SetFunctionDefinitions([]*gollm.FunctionDefinition) error { return nil }

func (*mockLLMChat) IsRetryableError(error) bool { return false }

func (*mockLLMChat) Initialize([]*api.Message) error { return nil }

func newMockLLMResponse(contents []any) *mockLLMResponse {
	var prompt string
	for _, c := range contents {
		if s, ok := c.(string); ok {
			prompt += s
		}
	}
	text, usage := mockLLMAnswer(prompt)
	return &mockLLMResponse{text: text, usage: usage}
}

type mockLLMResponse struct {
	text  string
	usage AgentTokenUsage
}

func (r *mockLLMResponse) UsageMetadata() any { return r.usage }

func (r *mockLLMResponse) Candidates() []gollm.Candidate { return []gollm.Candidate{r} }

func (r *mockLLMResponse) String() string { return r.text }

func (r *mockLLMResponse) Parts() []gollm.Part { return []gollm.Part{r} }

func (r *mockLLMResponse) AsText() (string, bool) { return r.text, true }

func (r *mockLLMResponse) AsFunctionCalls() ([]gollm.FunctionCall, bool) { return nil, false }
