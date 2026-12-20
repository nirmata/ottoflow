/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package agent

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nirmata/ottoflow/internal/auth"
)

// NewSecretRefPolicyClient returns c with the Secret reference namespace policy applied to every
// Secret read through it: the Secret must be in the authenticated caller's namespace or in allowed.
// The controller applies the same rule to an agentRef step's MCP tool credentials when a run starts
// (validateSecretRefPolicy, with --secret-ref-allowed-namespaces); the agent-executor applies it
// again where it reads the Secret. The runner's ServiceAccount is in the run's namespace, so the
// caller's namespace is the run's namespace. A read with no authenticated ServiceAccount is refused.
func NewSecretRefPolicyClient(c client.Client, allowed map[string]struct{}) client.Client {
	return &secretRefPolicyClient{Client: c, allowed: allowed}
}

type secretRefPolicyClient struct {
	client.Client
	allowed map[string]struct{}
}

func (c *secretRefPolicyClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, isSecret := obj.(*corev1.Secret); isSecret {
		if err := c.checkNamespace(ctx, key); err != nil {
			return err
		}
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c *secretRefPolicyClient) checkNamespace(ctx context.Context, key client.ObjectKey) error {
	username, _ := auth.ServiceAccountFromContext(ctx)
	callerNamespace, _, err := serviceaccount.SplitUsername(username)
	if err != nil {
		return fmt.Errorf("secret %s: no authenticated ServiceAccount to check the Secret reference namespace policy against", key)
	}
	if key.Namespace == callerNamespace {
		return nil
	}
	if _, ok := c.allowed[key.Namespace]; ok {
		return nil
	}
	return fmt.Errorf("secret %s is not in the caller's namespace %q, and namespace %q is not in the agent-executor's "+
		"--secret-ref-allowed-namespaces: move the Secret into namespace %q, or have an operator add %q to "+
		"--secret-ref-allowed-namespaces on both the controller and the agent-executor",
		key, callerNamespace, key.Namespace, callerNamespace, key.Namespace)
}
