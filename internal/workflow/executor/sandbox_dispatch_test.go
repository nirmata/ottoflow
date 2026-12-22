/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package executor

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
	"github.com/nirmata/ottoflow/internal/agent"
	"github.com/nirmata/ottoflow/internal/agent/sandbox"
	"github.com/nirmata/ottoflow/internal/auth"
)

const sandboxTestCaller = "system:serviceaccount:team-a:runner"

const sandboxTestNamespace = "team-a"

// fakeBackend records calls. Run blocks on block (if set) until the request context ends.
type fakeBackend struct {
	mu          sync.Mutex
	prepares    []sandbox.PrepareRequest
	runs        []sandbox.RunRequest
	cleanups    []*sandbox.Handle
	cleanupErrs []error // ctx.Err() seen by each Cleanup
	orphans     map[string][]*sandbox.Handle
	listed      []string

	prepareErr  error
	runErr      error
	readyBefore bool // call OnReady before runErr
	block       chan struct{}
	runStarted  chan struct{}
	response    *sandbox.RunResponse
}

func (b *fakeBackend) Prepare(_ context.Context, req sandbox.PrepareRequest) (*sandbox.Prepared, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.prepares = append(b.prepares, req)
	h := &sandbox.Handle{Workspace: req.Workspace, Sandbox: "of-test"}
	ph := map[string]string{}
	for _, c := range req.Credentials {
		ph[c.Key] = "ph:" + c.Key
	}
	return &sandbox.Prepared{Handle: h, Placeholders: ph}, b.prepareErr
}

func (b *fakeBackend) Run(ctx context.Context, _ *sandbox.Handle, req sandbox.RunRequest) (*sandbox.RunResponse, error) {
	b.mu.Lock()
	b.runs = append(b.runs, req)
	b.mu.Unlock()
	if b.runStarted != nil {
		b.runStarted <- struct{}{}
	}
	if b.block != nil {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-b.block:
		}
	}
	if b.runErr != nil {
		if b.readyBefore {
			req.OnReady()
		}
		return nil, b.runErr
	}
	req.OnReady()
	if b.response != nil {
		return b.response, nil
	}
	return &sandbox.RunResponse{StatusCode: http.StatusOK, ContentType: "application/json", Body: []byte(`{"content":"done"}`)}, nil
}

func (b *fakeBackend) Cleanup(ctx context.Context, h *sandbox.Handle) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.cleanups = append(b.cleanups, h)
	b.cleanupErrs = append(b.cleanupErrs, ctx.Err())
	return nil
}

func (b *fakeBackend) ListOrphans(_ context.Context, workspace string) ([]*sandbox.Handle, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.listed = append(b.listed, workspace)
	return b.orphans[workspace], nil
}

type fakeSAR struct {
	allowed bool
	reviews []*authorizationv1.SubjectAccessReview
}

func (f *fakeSAR) Create(_ context.Context, sar *authorizationv1.SubjectAccessReview, _ metav1.CreateOptions) (*authorizationv1.SubjectAccessReview, error) {
	f.reviews = append(f.reviews, sar)
	out := sar.DeepCopy()
	out.Status.Allowed = f.allowed
	return out, nil
}

type fakeVersioner struct {
	version string
	err     error
}

func (f *fakeVersioner) Version(context.Context) (string, error) { return f.version, f.err }

// countingExecutor fails the test if service mode ever runs.
type countingExecutor struct{ calls int }

func (c *countingExecutor) ExecuteAgent(context.Context, *ottoflowv1alpha1.Agent, string, map[string]interface{}, string) (string, agent.AgentTokenUsage, error) {
	c.calls++
	return "service", agent.AgentTokenUsage{}, nil
}

type sandboxFixture struct {
	backend    *fakeBackend
	sar        *fakeSAR
	versioner  *fakeVersioner
	dispatcher *SandboxDispatcher
	handler    *ExecHandler
	service    *countingExecutor
}

func sandboxAgent(ns string) *ottoflowv1alpha1.Agent {
	return &ottoflowv1alpha1.Agent{
		ObjectMeta: metav1.ObjectMeta{Name: "helper", Namespace: ns},
		Spec: ottoflowv1alpha1.AgentSpec{
			ModelProvider: "anthropic",
			ExecutionMode: ottoflowv1alpha1.AgentExecutionModeSandbox,
		},
	}
}

func newSandboxFixture(t *testing.T, cfg *SandboxNamespaces, maxConcurrent int, objs ...client.Object) *sandboxFixture {
	t.Helper()
	k8sClient := fake.NewClientBuilder().WithScheme(buildExecTestScheme()).WithObjects(objs...).Build()
	f := &sandboxFixture{
		backend:   &fakeBackend{},
		sar:       &fakeSAR{allowed: true},
		versioner: &fakeVersioner{version: "0.1.10"},
		service:   &countingExecutor{},
	}
	f.dispatcher = NewSandboxDispatcher(k8sClient, f.sar, f.backend, f.versioner, cfg, maxConcurrent)
	f.dispatcher.llmAPIKey = func(string) (string, error) { return "sk-real-llm-key", nil }
	f.dispatcher.CheckVersion(context.Background())
	f.handler = NewExecHandler(NewOttoFlowAgentExecutorWithAgentExecutor(k8sClient, f.service), f.sar).WithSandbox(f.dispatcher)
	return f
}

func defaultNamespaces() *SandboxNamespaces {
	return &SandboxNamespaces{Workspaces: map[string]string{sandboxTestNamespace: "ws-a"}}
}

func (f *sandboxFixture) call(ctx context.Context, ns string, header http.Header) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/"+ns+"/helper", strings.NewReader(`{"prompt":"hi"}`))
	r = r.WithContext(auth.WithCaller(ctx, auth.Caller{User: sandboxTestCaller, Groups: []string{
		"system:serviceaccounts", "system:serviceaccounts:team-a", "system:authenticated"}}))
	for k, v := range header {
		r.Header.Set(k, v[0])
	}
	w := httptest.NewRecorder()
	f.handler.ServeHTTP(w, r)
	return w
}

func execError(t *testing.T, w *httptest.ResponseRecorder) string {
	t.Helper()
	var e ExecErrorResponse
	if err := json.Unmarshal(w.Body.Bytes(), &e); err != nil {
		t.Fatalf("decoding error response %q: %v", w.Body.String(), err)
	}
	return e.Error
}

func TestSandboxDispatchSuccess(t *testing.T) {
	f := newSandboxFixture(t, defaultNamespaces(), 10, sandboxAgent(sandboxTestNamespace))
	w := f.call(context.Background(), sandboxTestNamespace, nil)

	if w.Code != http.StatusOK || w.Body.String() != `{"content":"done"}` {
		t.Fatalf("response = %d %s", w.Code, w.Body)
	}
	b := f.backend
	if len(b.prepares) != 1 || len(b.runs) != 1 || len(b.cleanups) != 1 {
		t.Fatalf("prepares=%d runs=%d cleanups=%d, want 1 each", len(b.prepares), len(b.runs), len(b.cleanups))
	}
	if b.prepares[0].Workspace != "ws-a" {
		t.Errorf("workspace = %q, want ws-a", b.prepares[0].Workspace)
	}
	cred := b.prepares[0].Credentials[0]
	if cred.Key != "llm" || cred.Value != "sk-real-llm-key" || cred.AuthStyle != sandbox.AuthHeader ||
		cred.HeaderName != "x-api-key" || cred.Endpoints[0].Host != "api.anthropic.com" {
		t.Errorf("LLM credential = %+v", cred)
	}
	body := b.runs[0].Body
	if bytes.Contains(body, []byte("sk-real-llm-key")) {
		t.Errorf("request body holds the real key: %s", body)
	}
	var sent ResolvedExecRequest
	if err := json.Unmarshal(body, &sent); err != nil {
		t.Fatal(err)
	}
	if sent.LLMAPIKey != "ph:llm" || sent.Prompt != "hi" || sent.Agent.Spec.ExecutionMode != "" {
		t.Errorf("sent request = %+v", sent)
	}
	if b.cleanupErrs[0] != nil {
		t.Errorf("cleanup ran on a dead context: %v", b.cleanupErrs[0])
	}
	if f.service.calls != 0 {
		t.Errorf("service mode ran %d times", f.service.calls)
	}
}

func TestSandboxDispatchRunFailureCleansUpWithoutResendOrFallback(t *testing.T) {
	for _, tc := range []struct {
		name      string
		ready     bool
		wantStage string
	}{
		{name: "fails after ready", ready: true, wantStage: "sandbox of-test run"},
		{name: "fails before ready", ready: false, wantStage: "sandbox of-test create"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSandboxFixture(t, defaultNamespaces(), 10, sandboxAgent(sandboxTestNamespace))
			f.backend.runErr = errors.New("connection reset")
			f.backend.readyBefore = tc.ready
			w := f.call(context.Background(), sandboxTestNamespace, nil)

			if w.Code != http.StatusInternalServerError || !strings.Contains(execError(t, w), tc.wantStage) {
				t.Errorf("response = %d %s, want stage %q", w.Code, w.Body, tc.wantStage)
			}
			if len(f.backend.runs) != 1 || len(f.backend.cleanups) != 1 || f.service.calls != 0 {
				t.Errorf("runs=%d cleanups=%d service=%d, want 1, 1, 0",
					len(f.backend.runs), len(f.backend.cleanups), f.service.calls)
			}
		})
	}
}

func TestSandboxDispatchPrepareFailureCleansUp(t *testing.T) {
	f := newSandboxFixture(t, defaultNamespaces(), 10, sandboxAgent(sandboxTestNamespace))
	f.backend.prepareErr = errors.New("import profile failed")
	w := f.call(context.Background(), sandboxTestNamespace, nil)

	if w.Code != http.StatusInternalServerError || !strings.Contains(execError(t, w), "prepare") {
		t.Errorf("response = %d %s", w.Code, w.Body)
	}
	if len(f.backend.runs) != 0 || len(f.backend.cleanups) != 1 || f.service.calls != 0 {
		t.Errorf("runs=%d cleanups=%d service=%d, want 0, 1, 0", len(f.backend.runs), len(f.backend.cleanups), f.service.calls)
	}
}

func TestSandboxDispatchCancelCleansUpOnFreshContext(t *testing.T) {
	f := newSandboxFixture(t, defaultNamespaces(), 10, sandboxAgent(sandboxTestNamespace))
	f.backend.block = make(chan struct{})
	f.backend.runStarted = make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan *httptest.ResponseRecorder)
	go func() { done <- f.call(ctx, sandboxTestNamespace, nil) }()
	<-f.backend.runStarted
	cancel()
	<-done

	if len(f.backend.runs) != 1 || len(f.backend.cleanups) != 1 {
		t.Fatalf("runs=%d cleanups=%d, want 1 each", len(f.backend.runs), len(f.backend.cleanups))
	}
	if f.backend.cleanupErrs[0] != nil {
		t.Errorf("cleanup context was already done: %v", f.backend.cleanupErrs[0])
	}
}

func TestSandboxDispatchRefusesCallerNotAllowedInAgentNamespace(t *testing.T) {
	f := newSandboxFixture(t, defaultNamespaces(), 10, sandboxAgent(sandboxTestNamespace))
	f.sar.allowed = false
	// Run headers name another namespace; they must not feed the check.
	w := f.call(context.Background(), sandboxTestNamespace, http.Header{
		HeaderWorkflowRunNamespace: {"team-b"}, HeaderWorkflowRunName: {"run-1"}, HeaderStep: {"ask"},
	})

	if w.Code != http.StatusForbidden || !strings.Contains(execError(t, w), "may not use agents") {
		t.Errorf("response = %d %s", w.Code, w.Body)
	}
	if len(f.backend.prepares) != 0 || f.service.calls != 0 {
		t.Errorf("prepares=%d service=%d after refusal", len(f.backend.prepares), f.service.calls)
	}
	ra := f.sar.reviews[0].Spec.ResourceAttributes
	spec := f.sar.reviews[0].Spec
	if spec.User != sandboxTestCaller || !slices.Contains(spec.Groups, "system:serviceaccounts:team-a") ||
		ra.Namespace != sandboxTestNamespace || ra.Verb != "use" || ra.Group != "ottoflow.nirmata.io" ||
		ra.Resource != "agents" || ra.Name != "helper" {
		t.Errorf("SAR spec = %+v, attributes = %+v", spec, ra)
	}
}

func TestSandboxDispatchRefusesUnmappedNamespace(t *testing.T) {
	f := newSandboxFixture(t, defaultNamespaces(), 10, sandboxAgent("team-b"))
	w := f.call(context.Background(), "team-b", nil)
	if w.Code != http.StatusForbidden || !strings.Contains(execError(t, w), "workspace") {
		t.Errorf("response = %d %s", w.Code, w.Body)
	}
	if len(f.backend.prepares) != 0 || f.service.calls != 0 {
		t.Errorf("prepares=%d service=%d", len(f.backend.prepares), f.service.calls)
	}
}

func TestSandboxNamespacesWorkspace(t *testing.T) {
	c := &SandboxNamespaces{
		SameNameWorkspaces: true,
		Workspaces:         map[string]string{sandboxTestNamespace: "ws-a", "a-very-long-namespace-name": "ws-long"},
	}
	for ns, want := range map[string]string{
		sandboxTestNamespace:         "ws-a",    // explicit wins over same-name
		"a-very-long-namespace-name": "ws-long", // explicit entry for an invalid name
		"team-c":                     "team-c",
		"exactly-19-chars-ok":        "exactly-19-chars-ok",
		"exactly-20-chars-bad":       "",
		"team--c":                    "",
		"Team-C":                     "",
	} {
		got, err := c.Workspace(ns)
		if (err == nil) != (want != "") || got != want {
			t.Errorf("Workspace(%q) = %q, %v; want %q", ns, got, err, want)
		}
	}
	explicitOnly := &SandboxNamespaces{Workspaces: map[string]string{sandboxTestNamespace: "ws-a"}}
	if _, err := explicitOnly.Workspace("team-c"); err == nil {
		t.Error("same-name rule applied while off")
	}
}

func TestSandboxDispatchCredentialsAndHosts(t *testing.T) {
	ns := sandboxTestNamespace
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "creds", Namespace: ns},
		Data: map[string][]byte{
			"token": []byte("real-bearer"), "key": []byte("real-apikey"),
			"username": []byte("u"), "password": []byte("p"), "env": []byte("real-env"),
		},
	}
	server := func(name string, transport ottoflowv1alpha1.TransportConfig, auth *ottoflowv1alpha1.AuthConfig, env ...corev1.EnvVar) *ottoflowv1alpha1.MCPServer {
		return &ottoflowv1alpha1.MCPServer{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec:       ottoflowv1alpha1.MCPServerSpec{Transport: transport, Auth: auth, Env: env},
		}
	}
	ref := func(key string) *ottoflowv1alpha1.SecretReference {
		return &ottoflowv1alpha1.SecretReference{Name: "creds", Key: key}
	}
	a := sandboxAgent(ns)
	a.Spec.MCPTools = []string{"bearer:t", "apikey:t", "basic:t", "open:t", "local:t"}
	f := newSandboxFixture(t, &SandboxNamespaces{
		Workspaces:       map[string]string{ns: "ws-a"},
		ExtraEgressHosts: map[string][]SandboxEgressHost{ns: {{Host: "api.example.com", Port: 443, Access: sandbox.AccessReadOnly}}},
	}, 10, a, secret,
		server("bearer", ottoflowv1alpha1.TransportConfig{Type: "http", Address: "https://bearer.example.com/mcp"},
			&ottoflowv1alpha1.AuthConfig{Type: "bearer", SecretRef: ref("token")}),
		server("apikey", ottoflowv1alpha1.TransportConfig{Type: "http", Address: "https://apikey.example.com:8443/mcp"},
			&ottoflowv1alpha1.AuthConfig{Type: "apiKey", SecretRef: ref("key")}),
		server("basic", ottoflowv1alpha1.TransportConfig{Type: "http", Address: "http://basic.example.com/mcp"},
			&ottoflowv1alpha1.AuthConfig{Type: "basic", SecretRef: ref("")}),
		server("open", ottoflowv1alpha1.TransportConfig{Type: "sse", Address: "https://open.example.com/sse"}, nil),
		server("local", ottoflowv1alpha1.TransportConfig{Type: "stdio", Command: []string{"uvx", "some-mcp"}}, nil,
			corev1.EnvVar{Name: "TOKEN", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "creds"}, Key: "env"}}}),
	)
	w := f.call(context.Background(), ns, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("response = %d %s", w.Code, w.Body)
	}

	p := f.backend.prepares[0]
	creds := map[string]sandbox.Credential{}
	for _, c := range p.Credentials {
		creds[c.Key] = c
	}
	wantCreds := map[string]sandbox.Credential{
		"mcp:bearer": {AuthStyle: sandbox.AuthBearer, Value: "real-bearer",
			Endpoints: []sandbox.Endpoint{{Host: "bearer.example.com", Port: 443, Access: sandbox.AccessReadWrite}}},
		"mcp:apikey": {AuthStyle: sandbox.AuthHeader, HeaderName: "X-Api-Key", Value: "real-apikey",
			Endpoints: []sandbox.Endpoint{{Host: "apikey.example.com", Port: 8443, Access: sandbox.AccessReadWrite}}},
		"mcp:basic": {AuthStyle: sandbox.AuthHeader, HeaderName: "Authorization",
			Value:     "Basic " + base64.StdEncoding.EncodeToString([]byte("u:p")),
			Endpoints: []sandbox.Endpoint{{Host: "basic.example.com", Port: 80, Access: sandbox.AccessReadWrite}}},
	}
	for key, want := range wantCreds {
		got := creds[key]
		if got.AuthStyle != want.AuthStyle || got.HeaderName != want.HeaderName || got.Value != want.Value ||
			!slices.Equal(got.Endpoints, want.Endpoints) {
			t.Errorf("credential %s = %+v, want %+v", key, got, want)
		}
	}
	if len(p.Credentials) != 4 { // three MCP servers and the LLM key
		t.Errorf("credentials = %d, want 4", len(p.Credentials))
	}
	wantHosts := []sandbox.Endpoint{
		{Host: "open.example.com", Port: 443, Access: sandbox.AccessReadWrite},
		{Host: "pypi.org", Port: 443, Access: sandbox.AccessReadOnly},
		{Host: "files.pythonhosted.org", Port: 443, Access: sandbox.AccessReadOnly},
		{Host: "api.example.com", Port: 443, Access: sandbox.AccessReadOnly},
	}
	for _, h := range wantHosts {
		if !slices.Contains(p.Hosts, h) {
			t.Errorf("hosts %v missing %v", p.Hosts, h)
		}
	}

	body := f.backend.runs[0].Body
	for _, secretValue := range []string{"real-bearer", "real-apikey", base64.StdEncoding.EncodeToString([]byte("u:p"))} {
		if bytes.Contains(body, []byte(secretValue)) {
			t.Errorf("request body holds %q", secretValue)
		}
	}
	var sent ResolvedExecRequest
	if err := json.Unmarshal(body, &sent); err != nil {
		t.Fatal(err)
	}
	if got := sent.MCPServers["bearer"].Auth.Token; got != "ph:mcp:bearer" {
		t.Errorf("bearer token = %q", got)
	}
	if got := sent.MCPServers["apikey"].Auth.ApiKey; got != "ph:mcp:apikey" {
		t.Errorf("api key = %q", got)
	}
	if b := sent.MCPServers["basic"]; b.Auth != nil || b.Headers["Authorization"] != "ph:mcp:basic" {
		t.Errorf("basic config = %+v", b)
	}
	if env := sent.MCPServers["local"].Env; !slices.Contains(env, "TOKEN=real-env") {
		t.Errorf("stdio env = %v, want the Secret value in the request", env)
	}
}

func TestSandboxDispatchOAuth2FailsClosed(t *testing.T) {
	ns := sandboxTestNamespace
	a := sandboxAgent(ns)
	a.Spec.MCPTools = []string{"oauth:t"}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "oauth", Namespace: ns},
		Data: map[string][]byte{"client_id": []byte("id"), "client_secret": []byte("s")}}
	srv := &ottoflowv1alpha1.MCPServer{
		ObjectMeta: metav1.ObjectMeta{Name: "oauth", Namespace: ns},
		Spec: ottoflowv1alpha1.MCPServerSpec{
			Transport: ottoflowv1alpha1.TransportConfig{Type: "http", Address: "https://oauth.example.com/mcp"},
			Auth: &ottoflowv1alpha1.AuthConfig{Type: "oauth2", OAuth2: &ottoflowv1alpha1.OAuth2Config{
				TokenURL: "https://idp.example.com/token", ClientCredentialsRef: &ottoflowv1alpha1.NamespacedSecretRef{Name: "oauth"}}},
		},
	}
	f := newSandboxFixture(t, defaultNamespaces(), 10, a, srv, secret)
	w := f.call(context.Background(), ns, nil)
	if w.Code != http.StatusBadRequest || !strings.Contains(execError(t, w), "oauth2 auth is not supported in sandbox mode") {
		t.Errorf("response = %d %s", w.Code, w.Body)
	}
	if len(f.backend.prepares) != 0 || f.service.calls != 0 {
		t.Errorf("prepares=%d service=%d", len(f.backend.prepares), f.service.calls)
	}
}

func TestSandboxDispatchPerRunTokens(t *testing.T) {
	a := sandboxAgent(sandboxTestNamespace)
	a.Spec.ModelProvider = "nirmata"
	f := newSandboxFixture(t, defaultNamespaces(), 10, a)
	env, _ := json.Marshal(map[string]string{"NIRMATA_LLM_TOKEN": "run-token", "NIRMATA_URL": "https://llm.example.com"})
	w := f.call(context.Background(), sandboxTestNamespace, http.Header{XLLMEnvHeader: {base64.StdEncoding.EncodeToString(env)}})
	if w.Code != http.StatusOK {
		t.Fatalf("response = %d %s", w.Code, w.Body)
	}
	p := f.backend.prepares[0]
	if len(p.Credentials) != 1 {
		t.Fatalf("credentials = %+v", p.Credentials)
	}
	c := p.Credentials[0]
	if c.Key != "llm-env:NIRMATA_LLM_TOKEN" || c.Value != "run-token" || c.AuthStyle != sandbox.AuthBearer ||
		c.Endpoints[0] != (sandbox.Endpoint{Host: "llm.example.com", Port: 443, Access: sandbox.AccessReadWrite}) {
		t.Errorf("credential = %+v", c)
	}
	var sent ResolvedExecRequest
	if err := json.Unmarshal(f.backend.runs[0].Body, &sent); err != nil {
		t.Fatal(err)
	}
	if sent.LLMEnv["NIRMATA_LLM_TOKEN"] != "ph:llm-env:NIRMATA_LLM_TOKEN" || sent.LLMEnv["NIRMATA_URL"] != "https://llm.example.com" {
		t.Errorf("sent llmEnv = %v", sent.LLMEnv)
	}
}

func TestSandboxDispatchMockProviderNeedsNoCredentialOrEgress(t *testing.T) {
	a := sandboxAgent("team-a")
	a.Spec.ModelProvider = "mock"
	f := newSandboxFixture(t, defaultNamespaces(), 10, a)
	f.dispatcher.llmAPIKey = func(string) (string, error) {
		t.Error("the mock provider read an LLM API key")
		return "", nil
	}
	w := f.call(context.Background(), "team-a", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("response = %d %s", w.Code, w.Body)
	}
	if p := f.backend.prepares[0]; len(p.Credentials) != 0 || len(p.Hosts) != 0 {
		t.Errorf("credentials = %+v, hosts = %+v; want none", p.Credentials, p.Hosts)
	}
}

func TestSandboxDispatchTakesSlotBeforeSetup(t *testing.T) {
	f := newSandboxFixture(t, defaultNamespaces(), 1, sandboxAgent(sandboxTestNamespace))
	f.backend.block = make(chan struct{})
	f.backend.runStarted = make(chan struct{}, 2)
	first := make(chan *httptest.ResponseRecorder)
	go func() { first <- f.call(context.Background(), sandboxTestNamespace, nil) }()
	<-f.backend.runStarted

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	w := f.call(ctx, sandboxTestNamespace, nil)
	if w.Code != http.StatusServiceUnavailable || !strings.Contains(execError(t, w), "concurrency") {
		t.Errorf("second call = %d %s", w.Code, w.Body)
	}
	f.backend.mu.Lock()
	prepares := len(f.backend.prepares)
	f.backend.mu.Unlock()
	if prepares != 1 {
		t.Errorf("prepares = %d, want 1: the waiting call must not set anything up", prepares)
	}

	close(f.backend.block)
	if w := <-first; w.Code != http.StatusOK {
		t.Errorf("first call = %d %s", w.Code, w.Body)
	}
	// The slot is free again.
	f.backend.block = nil
	if w := f.call(context.Background(), sandboxTestNamespace, nil); w.Code != http.StatusOK {
		t.Errorf("third call = %d %s", w.Code, w.Body)
	}
}

func TestSupportedSandboxVersion(t *testing.T) {
	for v, want := range map[string]bool{
		"0.1.10": true, "v0.1.10": true, "0.1.11": true, "0.1.99": true,
		"0.1.9": false, "0.2.0": false, "1.0.0": false, "0.1.10-rc1": false, "": false, "dev": false,
	} {
		if got := supportedSandboxVersion(v); got != want {
			t.Errorf("supportedSandboxVersion(%q) = %v, want %v", v, got, want)
		}
	}
}

func TestSandboxVersionRecheck(t *testing.T) {
	f := newSandboxFixture(t, defaultNamespaces(), 10, sandboxAgent(sandboxTestNamespace))

	f.versioner.version = "0.2.0"
	f.dispatcher.CheckVersion(context.Background())
	w := f.call(context.Background(), sandboxTestNamespace, nil)
	if w.Code != http.StatusServiceUnavailable || !strings.Contains(execError(t, w), "outside the supported range") {
		t.Errorf("unsupported version: response = %d %s", w.Code, w.Body)
	}

	f.versioner.version, f.versioner.err = "", errors.New("unavailable")
	f.dispatcher.CheckVersion(context.Background())
	if w := f.call(context.Background(), sandboxTestNamespace, nil); w.Code != http.StatusServiceUnavailable {
		t.Errorf("unreachable backend: response = %d %s", w.Code, w.Body)
	}
	if len(f.backend.prepares) != 0 || f.service.calls != 0 {
		t.Errorf("prepares=%d service=%d while off", len(f.backend.prepares), f.service.calls)
	}

	f.versioner.version, f.versioner.err = "0.1.12", nil
	f.dispatcher.CheckVersion(context.Background())
	if w := f.call(context.Background(), sandboxTestNamespace, nil); w.Code != http.StatusOK {
		t.Errorf("supported version again: response = %d %s", w.Code, w.Body)
	}
}

func TestSandboxDispatcherStartsOff(t *testing.T) {
	d := NewSandboxDispatcher(nil, &fakeSAR{}, &fakeBackend{}, &fakeVersioner{}, defaultNamespaces(), 1)
	if d.enabled.Load() {
		t.Error("dispatcher is on before any version check")
	}
}

func TestSandboxVersionReadErrorKeepsSandboxModeOn(t *testing.T) {
	f := newSandboxFixture(t, defaultNamespaces(), 10, sandboxAgent(sandboxTestNamespace))

	f.versioner.version, f.versioner.err = "", errors.New("unavailable")
	if !f.dispatcher.CheckVersion(context.Background()) {
		t.Error("CheckVersion reports sandbox mode off after a failed read while on")
	}
	if w := f.call(context.Background(), sandboxTestNamespace, nil); w.Code != http.StatusOK {
		t.Errorf("after a failed version read: response = %d %s", w.Code, w.Body)
	}
}

// scriptedVersioner returns errs in order, then version; block makes it wait for ctx to end.
type scriptedVersioner struct {
	mu      sync.Mutex
	errs    []error
	version string
	block   bool
	calls   int
}

func (v *scriptedVersioner) Version(ctx context.Context) (string, error) {
	v.mu.Lock()
	v.calls++
	block := v.block
	var err error
	if len(v.errs) > 0 {
		err, v.errs = v.errs[0], v.errs[1:]
	}
	v.mu.Unlock()
	if block {
		<-ctx.Done()
		return "", ctx.Err()
	}
	return v.version, err
}

func (v *scriptedVersioner) callCount() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.calls
}

var shortMaintenanceTiming = maintenanceTiming{
	tick: time.Hour, recheck: 10 * time.Millisecond, timeout: 50 * time.Millisecond,
}

func TestSandboxStartRechecksSoonWhileBackendUnreachable(t *testing.T) {
	v := &scriptedVersioner{errs: []error{errors.New("unavailable")}, version: "0.1.10"}
	d := NewSandboxDispatcher(nil, &fakeSAR{}, &fakeBackend{}, v, &SandboxNamespaces{}, 1)
	d.timing = shortMaintenanceTiming
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	d.Start(ctx)
	deadline := time.Now().Add(5 * time.Second)
	for !d.enabled.Load() {
		if time.Now().After(deadline) {
			t.Fatalf("sandbox mode still off after %d version reads", v.callCount())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestSandboxStartDoesNotBlockOnHungBackend(t *testing.T) {
	v := &scriptedVersioner{block: true}
	d := NewSandboxDispatcher(nil, &fakeSAR{}, &fakeBackend{}, v, &SandboxNamespaces{}, 1)
	d.timing = shortMaintenanceTiming
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	started := make(chan struct{})
	go func() {
		d.Start(ctx)
		close(started)
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("Start blocked on a hung backend")
	}
	// Each pass times out, so the loop keeps rechecking instead of hanging on the first read.
	deadline := time.Now().Add(5 * time.Second)
	for v.callCount() < 2 {
		if time.Now().After(deadline) {
			t.Fatal("maintenance pass did not time out on a hung backend")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestSandboxReaper(t *testing.T) {
	cfg := &SandboxNamespaces{SameNameWorkspaces: true, Workspaces: map[string]string{sandboxTestNamespace: "ws-a"}}
	other := sandboxAgent("team-c")
	invalid := sandboxAgent("team--d")
	f := newSandboxFixture(t, cfg, 10, sandboxAgent(sandboxTestNamespace), other, invalid)
	orphanA := &sandbox.Handle{Workspace: "ws-a", Sandbox: "of-aaaa"}
	orphanC := &sandbox.Handle{Workspace: "team-c", Providers: []string{"of-cccc-0"}}
	f.backend.orphans = map[string][]*sandbox.Handle{"ws-a": {orphanA}, "team-c": {orphanC}}

	f.dispatcher.Reap(context.Background())

	slices.Sort(f.backend.listed)
	if !slices.Equal(f.backend.listed, []string{"team-c", "ws-a"}) {
		t.Errorf("listed workspaces = %v, want [team-c ws-a]", f.backend.listed)
	}
	if len(f.backend.cleanups) != 2 || !slices.Contains(f.backend.cleanups, orphanA) || !slices.Contains(f.backend.cleanups, orphanC) {
		t.Errorf("cleanups = %v", f.backend.cleanups)
	}
}

func TestExecHandlerRefusesSandboxAgentWhileSandboxModeIsOff(t *testing.T) {
	k8sClient := fake.NewClientBuilder().WithScheme(buildExecTestScheme()).WithObjects(sandboxAgent(sandboxTestNamespace)).Build()
	service := &countingExecutor{}
	h := NewExecHandler(NewOttoFlowAgentExecutorWithAgentExecutor(k8sClient, service), &fakeSAR{allowed: true})
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/team-a/helper", strings.NewReader(`{"prompt":"hi"}`))
	h.ServeHTTP(w, r.WithContext(auth.WithCaller(r.Context(), auth.Caller{User: sandboxTestCaller})))
	if w.Code != http.StatusServiceUnavailable || service.calls != 0 {
		t.Errorf("response = %d %s, service calls = %d", w.Code, w.Body, service.calls)
	}
}
