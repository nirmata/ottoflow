/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package agent

import (
	"context"
	"fmt"
	"os"

	"github.com/GoogleCloudPlatform/kubectl-ai/gollm"
	"github.com/GoogleCloudPlatform/kubectl-ai/pkg/mcp"
	"sigs.k8s.io/controller-runtime/pkg/client"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
)

// BuildMCPClientConfig resolves an MCPServer into the client config service mode uses, so the
// sandbox gateway builds the same config before it swaps credentials for placeholders.
func BuildMCPClientConfig(ctx context.Context, k8sClient client.Client, mcpServer *ottoflowv1alpha1.MCPServer) (mcp.ClientConfig, error) {
	return buildMCPClientConfig(ctx, k8sClient, mcpServer, true)
}

// ResolveLLMAPIKey returns the operator's API key for modelProvider, read as service mode
// reads it: the mounted key file, else the process environment.
func ResolveLLMAPIKey(modelProvider string) (string, error) {
	e := &DefaultAgentExecutor{}
	id := e.mapProviderToID(modelProvider)
	if id == "" {
		return "", fmt.Errorf("unknown provider: %s", modelProvider)
	}
	key, err := e.readLLMKeyFile(id)
	if err != nil || key != "" {
		return key, err
	}
	if name := gollm.APIKeyEnvVar(id); name != "" {
		return os.Getenv(name), nil
	}
	return "", nil
}

type llmAPIKeyKey struct{}

// WithLLMAPIKey sets the API key the LLM client uses in place of the key file. The standalone
// executor sets it from the resolved request, where it is a sandbox placeholder.
func WithLLMAPIKey(ctx context.Context, key string) context.Context {
	if key == "" {
		return ctx
	}
	return context.WithValue(ctx, llmAPIKeyKey{}, key)
}

func llmAPIKeyFromContext(ctx context.Context) string {
	k, _ := ctx.Value(llmAPIKeyKey{}).(string)
	return k
}
