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

func mcpServerWithAuth(a *ottoflowv1alpha1.AuthConfig) *ottoflowv1alpha1.MCPServer {
	return &ottoflowv1alpha1.MCPServer{
		ObjectMeta: metav1.ObjectMeta{Name: "tools", Namespace: "team-a"},
		Spec: ottoflowv1alpha1.MCPServerSpec{
			Transport: ottoflowv1alpha1.TransportConfig{Type: "http", Address: "https://mcp.example.test"},
			Auth:      a,
		},
	}
}

func TestMCPServerValidator_WarnsOnSecretRefTheNamespacePolicyRefuses(t *testing.T) {
	m := mcpServerWithAuth(&ottoflowv1alpha1.AuthConfig{
		Type:      "bearer",
		SecretRef: &ottoflowv1alpha1.SecretReference{Name: "creds", Namespace: "team-b", Key: "token"},
		OAuth2: &ottoflowv1alpha1.OAuth2Config{TokenURL: "https://auth.example.test/token",
			ClientCredentialsRef: &ottoflowv1alpha1.NamespacedSecretRef{Name: "creds", Namespace: "team-c"},
			ClientSecretRef:      &ottoflowv1alpha1.SecretReference{Name: "creds", Namespace: "team-d", Key: "k"}},
	})
	for _, validate := range []func(*MCPServerValidator) ([]string, error){
		func(v *MCPServerValidator) ([]string, error) { return v.ValidateCreate(context.Background(), m) },
		func(v *MCPServerValidator) ([]string, error) { return v.ValidateUpdate(context.Background(), nil, m) },
	} {
		w, err := validate(&MCPServerValidator{})
		if err != nil {
			t.Fatalf("a warning case must not reject: %v", err)
		}
		if len(w) != 3 {
			t.Fatalf("warnings = %q, want one per cross-namespace ref", w)
		}
		for i, want := range []string{
			`spec.auth.secretRef.namespace "team-b"`,
			`spec.auth.oauth2.clientCredentialsRef.namespace "team-c"`,
			`spec.auth.oauth2.clientSecretRef.namespace "team-d"`,
		} {
			if !strings.Contains(w[i], want) || !strings.Contains(w[i], "--secret-ref-allowed-namespaces") {
				t.Errorf("warning %q does not name %s and the allowlist flag", w[i], want)
			}
		}
	}
}

func TestMCPServerValidator_NoWarningForSameOrAllowlistedNamespace(t *testing.T) {
	v := &MCPServerValidator{SecretRefAllowedNamespaces: map[string]struct{}{"shared": {}}}
	for name, ns := range map[string]string{"default namespace": "", "own namespace": "team-a", "allowlisted": "shared"} {
		m := mcpServerWithAuth(&ottoflowv1alpha1.AuthConfig{
			Type: "bearer", SecretRef: &ottoflowv1alpha1.SecretReference{Name: "creds", Namespace: ns, Key: "token"},
		})
		if w, err := v.ValidateCreate(context.Background(), m); err != nil || w != nil {
			t.Errorf("%s: warnings=%q err=%v, want none", name, w, err)
		}
	}
}
