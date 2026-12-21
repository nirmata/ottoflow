/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package auth

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"

	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
)

// CallerAPIGroup, CallerResource and CallerVerb name a virtual permission on a resource nothing
// serves, in a group reserved for it (never add a CRD there): a rule grants it only if its
// apiGroups, resources and verbs each list the value or "*".
const (
	CallerAPIGroup = "gate.ottoflow.nirmata.io"
	CallerResource = "callers"
	CallerVerb     = "invoke"
)

// AgentExecutorCallerResourceName is the resourceName of the caller permission for the agent executor.
// A ClusterRole that grants "invoke" on callers.gate.ottoflow.nirmata.io with this name is bound to runner SAs;
// the agent executor uses SubjectAccessReview against this permission to allow callers.
const AgentExecutorCallerResourceName = "agent-executor-caller"

// MCPCallerResourceName is the resourceName behind "who may invoke a
// workflow as an MCP tool". It is deliberately not AgentExecutorCallerResourceName:
// calling the agent executor and running any workflow in the cluster are
// different grants, and one ClusterRole for both would make the narrower one
// impossible to give out.
const MCPCallerResourceName = "mcp-caller"

type contextKey string

const callerContextKey contextKey = "caller"

// Caller is the identity TokenReview returned for a request.
type Caller struct {
	User   string
	Groups []string
}

// WithCaller returns ctx carrying the authenticated caller.
func WithCaller(ctx context.Context, c Caller) context.Context {
	return context.WithValue(ctx, callerContextKey, c)
}

// CallerFromContext returns the caller the Middleware authenticated, if any.
func CallerFromContext(ctx context.Context) (Caller, bool) {
	c, ok := ctx.Value(callerContextKey).(Caller)
	return c, ok
}

// TokenReviewAndSARAuthenticator authenticates by validating the bearer token (TokenReview)
// and then checking that the identity has a specific RBAC permission (SubjectAccessReview).
// This allows operators to manage "who can call the agent executor" via Kubernetes RBAC
// (a ClusterRole or Role, bound in the checked namespace) instead of an explicit allowlist in the binary.
type TokenReviewAndSARAuthenticator struct {
	k8sClient      kubernetes.Interface
	checkNamespace string
	checkResource  string // caller resourceName to check (e.g. AgentExecutorCallerResourceName)
	// audiences is sent as TokenReview.spec.audiences. Nil/empty omits the field, so the
	// apiserver validates against its own audience (the behaviour every pre-existing caller has).
	audiences []string
}

// NewTokenReviewAndSARAuthenticator allows identities with "invoke" on callers.gate.ottoflow.nirmata.io/checkResource in checkNamespace.
func NewTokenReviewAndSARAuthenticator(k8sClient kubernetes.Interface, checkNamespace, checkResource string) *TokenReviewAndSARAuthenticator {
	if checkResource == "" {
		checkResource = AgentExecutorCallerResourceName
	}
	return &TokenReviewAndSARAuthenticator{
		k8sClient:      k8sClient,
		checkNamespace: checkNamespace,
		checkResource:  checkResource,
	}
}

// WithAudiences returns a copy of the authenticator whose TokenReview requires the token to be
// issued for at least one of audiences. The receiver is unchanged, so callers that never call
// this keep today's apiserver-audience behaviour.
func (a *TokenReviewAndSARAuthenticator) WithAudiences(audiences ...string) *TokenReviewAndSARAuthenticator {
	c := *a
	c.audiences = append([]string(nil), audiences...)
	return &c
}

// AuthenticateRequest validates the bearer token and then checks RBAC via SubjectAccessReview.
func (a *TokenReviewAndSARAuthenticator) AuthenticateRequest(r *http.Request) (string, error) {
	c, err := a.authenticate(r)
	return c.User, err
}

func (a *TokenReviewAndSARAuthenticator) authenticate(r *http.Request) (Caller, error) {
	authHeader := r.Header.Get("Authorization")
	if authHeader == "" {
		return Caller{}, fmt.Errorf("missing Authorization header")
	}
	if !strings.HasPrefix(authHeader, "Bearer ") {
		return Caller{}, fmt.Errorf("invalid Authorization header format")
	}
	token := strings.TrimPrefix(authHeader, "Bearer ")

	ctx := r.Context()

	// 1) TokenReview to validate token and get identity
	tokenReview := &authenticationv1.TokenReview{
		Spec: authenticationv1.TokenReviewSpec{Token: token, Audiences: a.audiences},
	}
	result, err := a.k8sClient.AuthenticationV1().TokenReviews().Create(ctx, tokenReview, metav1.CreateOptions{})
	if err != nil {
		klog.V(4).ErrorS(err, "TokenReview API call failed")
		return Caller{}, fmt.Errorf("token validation failed: %w", err)
	}
	if !result.Status.Authenticated {
		klog.V(4).InfoS("TokenReview returned not authenticated", "error", result.Status.Error)
		return Caller{}, fmt.Errorf("token not authenticated: %s", result.Status.Error)
	}
	// An audience-unaware reviewer can answer authenticated=true without having checked the
	// requested audiences, so when audiences were asked for, the answer must name at least one.
	if len(a.audiences) > 0 && !slices.ContainsFunc(result.Status.Audiences, func(got string) bool { return slices.Contains(a.audiences, got) }) {
		return Caller{}, fmt.Errorf("token not validated for the required audience")
	}
	saName := result.Status.User.Username
	if !strings.HasPrefix(saName, "system:serviceaccount:") {
		return Caller{}, fmt.Errorf("invalid service account format: %s", saName)
	}

	// 2) SubjectAccessReview: can this identity invoke the caller resource in the check namespace?
	sar := &authorizationv1.SubjectAccessReview{
		Spec: authorizationv1.SubjectAccessReviewSpec{
			User:   saName,
			Groups: result.Status.User.Groups,
			ResourceAttributes: &authorizationv1.ResourceAttributes{
				Namespace: a.checkNamespace,
				Verb:      CallerVerb,
				Group:     CallerAPIGroup,
				Resource:  CallerResource,
				Name:      a.checkResource,
			},
		},
	}
	sarResult, err := a.k8sClient.AuthorizationV1().SubjectAccessReviews().Create(ctx, sar, metav1.CreateOptions{})
	if err != nil {
		klog.V(4).ErrorS(err, "SubjectAccessReview API call failed")
		return Caller{}, fmt.Errorf("permission check failed: %w", err)
	}
	if !sarResult.Status.Allowed {
		klog.Warningf("ServiceAccount %s denied: no %s on %s.%s/%s in namespace %s (SAR denied)",
			saName, CallerVerb, CallerResource, CallerAPIGroup, a.checkResource, a.checkNamespace)
		return Caller{}, fmt.Errorf("service account %s not allowed", saName)
	}

	klog.V(4).InfoS("Successfully authenticated request via RBAC", "serviceAccount", saName)
	return Caller{User: saName, Groups: result.Status.User.Groups}, nil
}

// Middleware creates an HTTP middleware that authenticates using TokenReview + SAR.
func (a *TokenReviewAndSARAuthenticator) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" || r.URL.Path == "/readyz" {
			next.ServeHTTP(w, r)
			return
		}
		caller, err := a.authenticate(r)
		if err != nil {
			klog.V(4).InfoS("Authentication failed", "error", err, "path", r.URL.Path)
			http.Error(w, fmt.Sprintf("Unauthorized: %v", err), http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r.WithContext(WithCaller(r.Context(), caller)))
	})
}
