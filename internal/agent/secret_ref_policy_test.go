/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package agent

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
	"github.com/nirmata/ottoflow/internal/auth"
)

const policySecretValue = "secret-value-not-for-errors"

// callerContext returns the request context the agent-executor's auth Middleware builds for a
// caller TokenReview identifies as username.
func callerContext(t *testing.T, username string) context.Context {
	t.Helper()
	cs := k8sfake.NewSimpleClientset()
	cs.PrependReactor("create", "tokenreviews", func(a k8stesting.Action) (bool, runtime.Object, error) {
		tr := a.(k8stesting.CreateAction).GetObject().(*authenticationv1.TokenReview)
		tr.Status = authenticationv1.TokenReviewStatus{Authenticated: true, User: authenticationv1.UserInfo{Username: username}}
		return true, tr, nil
	})
	cs.PrependReactor("create", "subjectaccessreviews", func(a k8stesting.Action) (bool, runtime.Object, error) {
		sar := a.(k8stesting.CreateAction).GetObject().(*authorizationv1.SubjectAccessReview)
		sar.Status.Allowed = true
		return true, sar, nil
	})
	var ctx context.Context
	next := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { ctx = r.Context() })
	req := httptest.NewRequest(http.MethodPost, "/api/exec/ns/agent", nil)
	req.Header.Set("Authorization", "Bearer token")
	auth.NewTokenReviewAndSARAuthenticator(cs, "ottoflow", auth.AgentExecutorCallerResourceName).
		Middleware(next).ServeHTTP(httptest.NewRecorder(), req)
	if ctx == nil {
		t.Fatal("the Middleware did not authenticate the caller")
	}
	return ctx
}

func policyTestServer(namespace string, spec ottoflowv1alpha1.MCPServerSpec) *ottoflowv1alpha1.MCPServer {
	return &ottoflowv1alpha1.MCPServer{ObjectMeta: metav1.ObjectMeta{Name: "tools", Namespace: namespace}, Spec: spec}
}

func httpServerSpec(auth *ottoflowv1alpha1.AuthConfig) ottoflowv1alpha1.MCPServerSpec {
	return ottoflowv1alpha1.MCPServerSpec{
		Transport: ottoflowv1alpha1.TransportConfig{Type: "http", Address: "https://mcp.example.test"},
		Auth:      auth,
	}
}

func bearerAuth(secretNamespace string) *ottoflowv1alpha1.AuthConfig {
	return &ottoflowv1alpha1.AuthConfig{Type: "bearer",
		SecretRef: &ottoflowv1alpha1.SecretReference{Name: "creds", Namespace: secretNamespace, Key: "token"}}
}

func policySecret(namespace string) *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "creds", Namespace: namespace},
		Data: map[string][]byte{
			"token": []byte(policySecretValue), "client_id": []byte("id"), "client_secret": []byte(policySecretValue),
		}}
}

// resolveThroughPolicy reads the MCPServer as the agent-executor does: through
// NewSecretRefPolicyClient, with the manager and the factory sharing the wrapped client.
func resolveThroughPolicy(
	ctx context.Context, t *testing.T, allowed map[string]struct{}, srv *ottoflowv1alpha1.MCPServer, objs ...client.Object,
) (*capturingBuilder, error) {
	t.Helper()
	s := runtime.NewScheme()
	utilruntime.Must(ottoflowv1alpha1.AddToScheme(s))
	utilruntime.Must(corev1.AddToScheme(s))
	c := NewSecretRefPolicyClient(fake.NewClientBuilder().WithScheme(s).WithObjects(append(objs, srv)...).Build(), allowed)
	b := &capturingBuilder{}
	_, err := NewMCPClientManager(c, NewDefaultMCPClientFactoryWithBuilder(c, b, true)).GetClient(ctx, srv.Name, srv.Namespace)
	return b, err
}

func TestSecretRefPolicyRefusesSecretOutsideCallerNamespace(t *testing.T) {
	ctx := callerContext(t, "system:serviceaccount:team-a:wf-runner")
	for name, srv := range map[string]*ottoflowv1alpha1.MCPServer{
		"auth.secretRef": policyTestServer("team-a", httpServerSpec(bearerAuth("team-b"))),
		"oauth2.clientCredentialsRef": policyTestServer("team-a", httpServerSpec(&ottoflowv1alpha1.AuthConfig{
			Type: "oauth2", OAuth2: &ottoflowv1alpha1.OAuth2Config{TokenURL: "https://auth.example.test/token",
				ClientCredentialsRef: &ottoflowv1alpha1.NamespacedSecretRef{Name: "creds", Namespace: "team-b"}},
		})),
		"oauth2.clientSecretRef": policyTestServer("team-a", httpServerSpec(&ottoflowv1alpha1.AuthConfig{
			Type: "oauth2", OAuth2: &ottoflowv1alpha1.OAuth2Config{TokenURL: "https://auth.example.test/token", ClientID: "id",
				ClientSecretRef: &ottoflowv1alpha1.SecretReference{Name: "creds", Namespace: "team-b", Key: "client_secret"}},
		})),
		// An Agent in team-b used by a run in team-a: the MCPServer's env Secret is in team-b too.
		"env secretKeyRef": policyTestServer("team-b", ottoflowv1alpha1.MCPServerSpec{
			Transport: ottoflowv1alpha1.TransportConfig{Type: "stdio", Command: []string{"mcp-server"}},
			Env:       []corev1.EnvVar{secretEnv("TOKEN", "creds", "token", nil)},
		}),
		// A refused optional ref is an error, not an unset variable.
		"optional env secretKeyRef": policyTestServer("team-b", ottoflowv1alpha1.MCPServerSpec{
			Transport: ottoflowv1alpha1.TransportConfig{Type: "stdio", Command: []string{"mcp-server"}},
			Env:       []corev1.EnvVar{secretEnv("TOKEN", "creds", "token", ptr.To(true))},
		}),
	} {
		t.Run(name, func(t *testing.T) {
			b, err := resolveThroughPolicy(ctx, t, nil, srv, policySecret("team-b"))
			if err == nil {
				t.Fatalf("resolved a Secret in team-b for a caller in team-a: config %+v", b.cfg)
			}
			msg := err.Error()
			for _, want := range []string{
				"MCPServer " + srv.Namespace + "/tools", `secret team-b/creds is not in the caller's namespace "team-a"`,
				"--secret-ref-allowed-namespaces",
			} {
				if !strings.Contains(msg, want) {
					t.Errorf("error %q does not contain %q", msg, want)
				}
			}
			if strings.Contains(msg, policySecretValue) {
				t.Errorf("error carries the Secret's value: %q", msg)
			}
			if b.cfg.Name != "" {
				t.Errorf("client built after a refused Secret read: %+v", b.cfg)
			}
		})
	}
}

func TestSecretRefPolicyAllowsCallerNamespaceAndAllowlist(t *testing.T) {
	ctx := callerContext(t, "system:serviceaccount:team-a:wf-runner")
	for name, tc := range map[string]struct {
		srv     *ottoflowv1alpha1.MCPServer
		secret  *corev1.Secret
		allowed map[string]struct{}
	}{
		"same namespace, default": {
			srv: policyTestServer("team-a", httpServerSpec(bearerAuth(""))), secret: policySecret("team-a"),
		},
		"allowlisted namespace": {
			srv: policyTestServer("team-a", httpServerSpec(bearerAuth("shared"))), secret: policySecret("shared"),
			allowed: map[string]struct{}{"shared": {}},
		},
		// The run's namespace, named from an MCPServer in another namespace (an Agent in team-b).
		"caller namespace from another MCPServer namespace": {
			srv: policyTestServer("team-b", httpServerSpec(bearerAuth("team-a"))), secret: policySecret("team-a"),
		},
	} {
		t.Run(name, func(t *testing.T) {
			b, err := resolveThroughPolicy(ctx, t, tc.allowed, tc.srv, tc.secret)
			if err != nil {
				t.Fatal(err)
			}
			if b.cfg.Auth == nil || b.cfg.Auth.Token != policySecretValue {
				t.Fatalf("auth = %+v, want the Secret's token", b.cfg.Auth)
			}
		})
	}
}

func TestSecretRefPolicyRefusesSecretReadWithoutCaller(t *testing.T) {
	_, err := resolveThroughPolicy(context.Background(), t, map[string]struct{}{"team-a": {}},
		policyTestServer("team-a", httpServerSpec(bearerAuth(""))), policySecret("team-a"))
	if err == nil || !strings.Contains(err.Error(), "no authenticated ServiceAccount") {
		t.Fatalf("err = %v, want a refusal with no authenticated caller", err)
	}
}

// Only Secret reads are checked: an MCPServer with no Secret builds with no caller at all.
func TestSecretRefPolicyLeavesOtherReadsAlone(t *testing.T) {
	b, err := resolveThroughPolicy(context.Background(), t, nil, policyTestServer("team-a", httpServerSpec(nil)))
	if err != nil {
		t.Fatal(err)
	}
	if b.cfg.URL != "https://mcp.example.test" {
		t.Fatalf("config = %+v", b.cfg)
	}
}

// A Secret List would skip the per-Secret namespace check, so it is refused, even in the caller's own
// namespace, and the wrapped client offers no Watch. Other lists pass through.
func TestSecretRefPolicyRefusesSecretListAndWatch(t *testing.T) {
	ctx := callerContext(t, "system:serviceaccount:team-a:wf-runner")
	s := runtime.NewScheme()
	utilruntime.Must(ottoflowv1alpha1.AddToScheme(s))
	utilruntime.Must(corev1.AddToScheme(s))
	c := NewSecretRefPolicyClient(fake.NewClientBuilder().WithScheme(s).
		WithObjects(policySecret("team-a"), policySecret("team-b"), policyTestServer("team-a", httpServerSpec(nil))).Build(), nil)
	for name, opts := range map[string][]client.ListOption{
		"all namespaces": nil, "caller namespace": {client.InNamespace("team-a")}, "other namespace": {client.InNamespace("team-b")},
	} {
		secrets := &corev1.SecretList{}
		if err := c.List(ctx, secrets, opts...); err == nil || !strings.Contains(err.Error(), "listing Secrets is not allowed") {
			t.Errorf("%s: List returned %d Secrets, err %v; want a refusal", name, len(secrets.Items), err)
		}
		if len(secrets.Items) != 0 {
			t.Errorf("%s: a refused List filled in %d Secrets", name, len(secrets.Items))
		}
	}
	servers := &ottoflowv1alpha1.MCPServerList{}
	if err := c.List(ctx, servers); err != nil || len(servers.Items) != 1 {
		t.Errorf("MCPServer List = %d items, %v; want 1, nil", len(servers.Items), err)
	}
	if _, ok := c.(client.WithWatch); ok {
		t.Error("the wrapped client offers Watch, which reads Secrets without the namespace check")
	}
}
