/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package webhook

import (
	"context"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
)

func agentWithConfig(config map[string]string) *ottoflowv1alpha1.Agent {
	return &ottoflowv1alpha1.Agent{
		ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: "default"},
		Spec:       ottoflowv1alpha1.AgentSpec{Config: config},
	}
}

func TestAgentValidatorConfigWarnings(t *testing.T) {
	tests := []struct {
		name         string
		provider     string
		config       map[string]string
		thinking     *ottoflowv1alpha1.AgentThinking
		wantCount    int
		wantContains []string
	}{
		{
			name:         "azure-openai is reported as unsupported with no config",
			provider:     "azure-openai",
			wantCount:    1,
			wantContains: []string{"azure-openai is not supported"},
		},
		{
			name:         "azure-openai is reported as unsupported with config",
			provider:     "azure-openai",
			config:       map[string]string{"skipVerifySSL": "false"},
			wantCount:    1,
			wantContains: []string{"azure-openai is not supported"},
		},
		{
			name:         "non-empty thinking on a provider other than anthropic is reported",
			provider:     "openai",
			thinking:     &ottoflowv1alpha1.AgentThinking{Type: "disabled"},
			wantCount:    1,
			wantContains: []string{"spec.thinking", "only for modelProvider anthropic", "FAIL", `"openai"`},
		},
		{
			name:         "effort-only thinking on a provider other than anthropic is reported",
			provider:     "openai",
			thinking:     &ottoflowv1alpha1.AgentThinking{Effort: "low"},
			wantCount:    1,
			wantContains: []string{"spec.thinking", "only for modelProvider anthropic", "FAIL", `"openai"`},
		},
		{
			name:      "empty thinking on a provider other than anthropic produces no warnings",
			provider:  "openai",
			thinking:  &ottoflowv1alpha1.AgentThinking{},
			wantCount: 0,
		},
		{
			name:      "thinking on anthropic produces no warnings",
			provider:  "anthropic",
			thinking:  &ottoflowv1alpha1.AgentThinking{Type: "disabled", Effort: "low"},
			wantCount: 0,
		},
		{
			name:      "openai produces no warnings",
			provider:  "openai",
			wantCount: 0,
		},
		{
			name:      "no config produces no warnings",
			config:    nil,
			wantCount: 0,
		},
		{
			name:      "skipVerifySSL=false is accepted silently",
			config:    map[string]string{"skipVerifySSL": "false"},
			wantCount: 0,
		},
		{
			name:         "skipVerifySSL=true is reported as no longer honored",
			config:       map[string]string{"skipVerifySSL": "true"},
			wantCount:    1,
			wantContains: []string{"skipVerifySSL", "no longer honored", "FAIL"},
		},
		{
			name:         "endpoint is reported as allowlist-gated",
			config:       map[string]string{"endpoint": "https://llm.example.com"},
			wantCount:    1,
			wantContains: []string{"endpoint", "AGENT_LLM_ENDPOINT_ALLOWLIST", "origin-only", "FAIL", "google, gemini"},
		},
		{
			// The CRD doc-comment advertises apiKey/baseURL, but no executor in this build
			// reads them. Silently dropping them was the originally reported bug.
			name:         "keys no executor reads are reported",
			config:       map[string]string{"apiKey": "sk-x", "baseURL": "https://x"},
			wantCount:    1,
			wantContains: []string{"apiKey", "baseURL", "not read by the built-in agent executor"},
		},
		{
			name:         "malformed skipVerifySSL is reported",
			config:       map[string]string{"skipVerifySSL": "yes"},
			wantCount:    1,
			wantContains: []string{"skipVerifySSL", "treated as false"},
		},
		{
			name:         "malformed known key and unknown key are reported separately",
			config:       map[string]string{"skipVerifySSL": "yes", "projectId": "p"},
			wantCount:    2,
			wantContains: []string{"skipVerifySSL", "projectId"},
		},
	}

	v := &AgentValidator{}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a := agentWithConfig(tc.config)
			a.Spec.ModelProvider = tc.provider
			a.Spec.Thinking = tc.thinking
			warnings, err := v.ValidateCreate(context.Background(), a)
			if err != nil {
				t.Fatalf("ValidateCreate returned an error, want warnings only: %v", err)
			}
			if len(warnings) != tc.wantCount {
				t.Fatalf("got %d warnings %v, want %d", len(warnings), warnings, tc.wantCount)
			}
			joined := strings.Join(warnings, " | ")
			for _, want := range tc.wantContains {
				if !strings.Contains(joined, want) {
					t.Errorf("warnings %q do not mention %q", joined, want)
				}
			}
		})
	}
}

// Unknown config keys must never block admission: spec.config is free-form and an
// alternative AgentExecutor may read keys this build does not know about.
func TestAgentValidatorConfigNeverRejects(t *testing.T) {
	v := &AgentValidator{}
	agent := agentWithConfig(map[string]string{"totallyUnknown": "v", "skipVerifySSL": "maybe"})

	if _, err := v.ValidateCreate(context.Background(), agent); err != nil {
		t.Errorf("ValidateCreate rejected an Agent with unknown config: %v", err)
	}
	if _, err := v.ValidateUpdate(context.Background(), agentWithConfig(nil), agent); err != nil {
		t.Errorf("ValidateUpdate rejected an Agent with unknown config: %v", err)
	}
	if _, err := v.ValidateDelete(context.Background(), agent); err != nil {
		t.Errorf("ValidateDelete returned an error: %v", err)
	}
}

func TestAgentValidatorExecutionMode(t *testing.T) {
	tests := []struct {
		name    string
		mode    ottoflowv1alpha1.AgentExecutionMode
		enabled bool
		wantErr bool
	}{
		{name: "unset is allowed", mode: ""},
		{name: "service is allowed", mode: ottoflowv1alpha1.AgentExecutionModeService},
		{name: "sandbox is rejected while sandbox mode is off", mode: ottoflowv1alpha1.AgentExecutionModeSandbox, wantErr: true},
		{name: "sandbox is allowed while sandbox mode is on", mode: ottoflowv1alpha1.AgentExecutionModeSandbox, enabled: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := &AgentValidator{SandboxEnabled: tt.enabled}
			agent := agentWithConfig(nil)
			agent.Spec.ExecutionMode = tt.mode

			_, createErr := v.ValidateCreate(context.Background(), agent)
			_, updateErr := v.ValidateUpdate(context.Background(), agentWithConfig(nil), agent)
			for op, err := range map[string]error{"ValidateCreate": createErr, "ValidateUpdate": updateErr} {
				if tt.wantErr {
					if err == nil || !strings.Contains(err.Error(), `spec.executionMode "sandbox" is off in this installation`) {
						t.Errorf("%s: got %v, want the sandbox rejection", op, err)
					}
				} else if err != nil {
					t.Errorf("%s rejected executionMode %q: %v", op, tt.mode, err)
				}
			}
		})
	}
}
