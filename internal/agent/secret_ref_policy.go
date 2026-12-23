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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nirmata/ottoflow/internal/auth"
)

// NewSecretRefPolicyClient wraps c so that a Get of a *corev1.Secret in neither the authenticated
// caller's namespace nor allowed is refused: the controller's validateSecretRefPolicy rule, applied
// at the read. The runner's ServiceAccount is in the run's namespace.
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

// List refuses a *corev1.SecretList, which the namespace check cannot cover: the agent-executor reads
// each Secret by name. The wrapper offers no Watch, since it embeds client.Client, not client.WithWatch.
func (c *secretRefPolicyClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, isSecretList := list.(*corev1.SecretList); isSecretList {
		return errors.New("listing Secrets is not allowed: the agent-executor reads a Secret by name, " +
			"so that the Secret reference namespace policy applies")
	}
	return c.Client.List(ctx, list, opts...)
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
		"--secret-ref-allowed-namespaces: use a Secret in namespace %q (for an env secretKeyRef, an Agent and its "+
		"MCPServer in that namespace), or have an operator add %q to --secret-ref-allowed-namespaces on both the "+
		"controller and the agent-executor",
		key, callerNamespace, key.Namespace, callerNamespace, key.Namespace)
}
