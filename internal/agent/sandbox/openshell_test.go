/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package sandbox

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	osv1 "github.com/ai-openshell/sdk-go/openshell/v1"
	dm "github.com/ai-openshell/sdk-go/proto/datamodelv1"
	pb "github.com/ai-openshell/sdk-go/proto/openshellv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// fakeGateway is an in-memory OpenShell gateway served over real gRPC.
type fakeGateway struct {
	pb.UnimplementedOpenShellServer

	mu        sync.Mutex
	sandboxes map[string]*pb.Sandbox
	created   []*pb.CreateSandboxRequest
	providers map[string]*dm.Provider
	profiles  map[string]*pb.ProviderProfile
	execs     [][]string
	deleted   []string
	// Health probes that fail before the executor answers.
	unhealthy int
	// Exit code the executor exits with at once, or -1 to keep running.
	exitAt   int32
	handler  http.HandlerFunc
	posts    int
	failSend bool
}

func newFakeGateway() *fakeGateway {
	return &fakeGateway{
		sandboxes: map[string]*pb.Sandbox{},
		providers: map[string]*dm.Provider{},
		profiles:  map[string]*pb.ProviderProfile{},
		exitAt:    -1,
	}
}

func meta(name string, created time.Time) *dm.ObjectMeta {
	return &dm.ObjectMeta{Id: name, Name: name, CreatedTime: timestamppb.New(created)}
}

func (f *fakeGateway) Health(context.Context, *pb.HealthRequest) (*pb.HealthResponse, error) {
	return &pb.HealthResponse{Status: pb.ServiceStatus_SERVICE_STATUS_HEALTHY, Version: "0.1.10"}, nil
}

func (f *fakeGateway) CreateSandbox(_ context.Context, req *pb.CreateSandboxRequest) (*pb.SandboxResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.created = append(f.created, req)
	sb := &pb.Sandbox{
		Metadata: meta(req.GetName(), time.Now()),
		Spec:     req.GetSpec(),
		Status:   &pb.SandboxStatus{Phase: pb.SandboxPhase_SANDBOX_PHASE_PROVISIONING},
	}
	f.sandboxes[req.GetName()] = sb
	return &pb.SandboxResponse{Sandbox: sb}, nil
}

func (f *fakeGateway) GetSandbox(_ context.Context, req *pb.GetSandboxRequest) (*pb.SandboxResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sb, ok := f.sandboxes[req.GetName()]
	if !ok {
		return nil, status.Error(codes.NotFound, "sandbox not found")
	}
	// The first Get reports the create-time phase; later ones report Ready.
	resp := &pb.SandboxResponse{Sandbox: proto.Clone(sb).(*pb.Sandbox)}
	sb.Status.Phase = pb.SandboxPhase_SANDBOX_PHASE_READY
	return resp, nil
}

func (f *fakeGateway) ListSandboxes(context.Context, *pb.ListSandboxesRequest) (*pb.ListSandboxesResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := &pb.ListSandboxesResponse{}
	for _, sb := range f.sandboxes {
		out.Sandboxes = append(out.Sandboxes, sb)
	}
	return out, nil
}

func (f *fakeGateway) DeleteSandbox(_ context.Context, req *pb.DeleteSandboxRequest) (*pb.DeleteSandboxResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, "sandbox/"+req.GetName())
	if _, ok := f.sandboxes[req.GetName()]; !ok {
		return &pb.DeleteSandboxResponse{Outcome: pb.DeletionOutcome_DELETION_OUTCOME_ALREADY_ABSENT}, nil
	}
	delete(f.sandboxes, req.GetName())
	return &pb.DeleteSandboxResponse{Outcome: pb.DeletionOutcome_DELETION_OUTCOME_COMPLETED}, nil
}

func (f *fakeGateway) ExecSandbox(req *pb.ExecSandboxRequest, stream grpc.ServerStreamingServer[pb.ExecSandboxEvent]) error {
	f.mu.Lock()
	f.execs = append(f.execs, req.GetCommand())
	exitAt := f.exitAt
	f.mu.Unlock()
	if exitAt >= 0 {
		_ = stream.Send(&pb.ExecSandboxEvent{Payload: &pb.ExecSandboxEvent_Stderr{Stderr: &pb.ExecSandboxStderr{Data: []byte("bad flag")}}})
		return stream.Send(&pb.ExecSandboxEvent{Payload: &pb.ExecSandboxEvent_Exit{Exit: &pb.ExecSandboxExit{ExitCode: exitAt}}})
	}
	<-stream.Context().Done()
	return nil
}

// ForwardTcp serves one HTTP request per stream: health probes from the
// unhealthy counter, everything else from handler.
func (f *fakeGateway) ForwardTcp(stream grpc.BidiStreamingServer[pb.TcpForwardFrame, pb.TcpForwardFrame]) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	client, server := net.Pipe()
	defer func() { _ = client.Close() }()
	go func() {
		for {
			frame, err := stream.Recv()
			if err != nil {
				_ = client.Close()
				return
			}
			if _, err := client.Write(frame.GetData()); err != nil {
				return
			}
		}
	}()
	go f.serveOne(server)
	buf := make([]byte, 32*1024)
	for {
		n, err := client.Read(buf)
		if n > 0 {
			if sendErr := stream.Send(&pb.TcpForwardFrame{Payload: &pb.TcpForwardFrame_Data{Data: append([]byte(nil), buf[:n]...)}}); sendErr != nil {
				return sendErr
			}
		}
		if err != nil {
			return nil
		}
	}
}

func (f *fakeGateway) serveOne(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	req, err := http.ReadRequest(bufio.NewReader(conn))
	if err != nil {
		return
	}
	rec := httptest.NewRecorder()
	f.mu.Lock()
	switch {
	case req.URL.Path == healthzPath && f.unhealthy > 0:
		f.unhealthy--
		f.mu.Unlock()
		rec.WriteHeader(http.StatusServiceUnavailable)
	case req.URL.Path == healthzPath:
		f.mu.Unlock()
		rec.WriteHeader(http.StatusOK)
	default:
		f.posts++
		fail := f.failSend
		f.mu.Unlock()
		if fail {
			return // drop the connection after the request arrives
		}
		f.handler(rec, req)
	}
	_ = rec.Result().Write(conn)
}

func (f *fakeGateway) CreateProvider(_ context.Context, req *pb.CreateProviderRequest) (*pb.ProviderResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p := req.GetProvider()
	if p.GetMetadata() == nil {
		p.Metadata = &dm.ObjectMeta{}
	}
	p.Metadata.CreatedTime = timestamppb.Now()
	f.providers[p.GetMetadata().GetName()] = p
	return &pb.ProviderResponse{Provider: p}, nil
}

func (f *fakeGateway) ListProviders(context.Context, *pb.ListProvidersRequest) (*pb.ListProvidersResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := &pb.ListProvidersResponse{}
	for _, p := range f.providers {
		out.Providers = append(out.Providers, p)
	}
	return out, nil
}

func (f *fakeGateway) DeleteProvider(_ context.Context, req *pb.DeleteProviderRequest) (*pb.DeleteProviderResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, "provider/"+req.GetName())
	delete(f.providers, req.GetName())
	return &pb.DeleteProviderResponse{Outcome: pb.DeletionOutcome_DELETION_OUTCOME_COMPLETED}, nil
}

func (f *fakeGateway) ImportProviderProfiles(_ context.Context, req *pb.ImportProviderProfilesRequest) (*pb.ImportProviderProfilesResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := &pb.ImportProviderProfilesResponse{Imported: true}
	for _, item := range req.GetProfiles() {
		f.profiles[item.GetProfile().GetId()] = item.GetProfile()
		out.Profiles = append(out.Profiles, item.GetProfile())
	}
	return out, nil
}

func (f *fakeGateway) ListProviderProfiles(context.Context, *pb.ListProviderProfilesRequest) (*pb.ListProviderProfilesResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := &pb.ListProviderProfilesResponse{}
	for _, p := range f.profiles {
		out.Profiles = append(out.Profiles, p)
	}
	return out, nil
}

func (f *fakeGateway) DeleteProviderProfile(_ context.Context, req *pb.DeleteProviderProfileRequest) (*pb.DeleteProviderProfileResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, "profile/"+req.GetId())
	delete(f.profiles, req.GetId())
	return &pb.DeleteProviderProfileResponse{Outcome: pb.DeletionOutcome_DELETION_OUTCOME_COMPLETED}, nil
}

func startFake(t *testing.T, f *fakeGateway) *OpenShell {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	pb.RegisterOpenShellServer(srv, f)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	client, err := osv1.NewClient(osv1.Config{Address: "http://" + lis.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	o, err := NewOpenShell(client, OpenShellConfig{
		Image:        "executor:test",
		Command:      []string{"/agent-executor", "--standalone"},
		Port:         8080,
		Binaries:     []string{"/agent-executor"},
		PollInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func testContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func llmCredential() Credential {
	return Credential{
		Key:        "llm",
		Value:      "sk-secret",
		AuthStyle:  AuthHeader,
		HeaderName: "x-api-key",
		Endpoints:  []Endpoint{{Host: "api.anthropic.com", Port: 443, Access: AccessReadWrite}},
	}
}

func TestPrepareCreatesProfilesAndProviders(t *testing.T) {
	f := newFakeGateway()
	o := startFake(t, f)
	ctx := testContext(t)

	p, err := o.Prepare(ctx, PrepareRequest{
		Workspace: "team-a",
		Credentials: []Credential{llmCredential(), {
			Key:       "mcp",
			Value:     "tok",
			AuthStyle: AuthBearer,
			Endpoints: []Endpoint{{Host: "mcp.example.com", Port: 443, Access: AccessReadWrite}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	name := p.Handle.Sandbox
	if len(name) != 19 || !strings.HasPrefix(name, "of-") {
		t.Fatalf("sandbox name %q: want of- prefix and 19 characters", name)
	}
	want := map[string]string{"llm": "${OF_CRED_0}", "mcp": "${OF_CRED_1}"}
	for k, v := range want {
		if p.Placeholders[k] != v {
			t.Errorf("placeholder %s = %q, want %q", k, p.Placeholders[k], v)
		}
	}
	for _, v := range p.Placeholders {
		if strings.Contains(v, "sk-secret") {
			t.Errorf("placeholder %q leaks a value", v)
		}
	}

	prof := f.profiles[name+"-0"]
	if prof == nil {
		t.Fatalf("profile %s-0 not imported", name)
	}
	cred := prof.GetCredentials()[0]
	if cred.GetAuthStyle() != "header" || cred.GetHeaderName() != "x-api-key" || cred.GetEnvVars()[0] != "OF_CRED_0" {
		t.Errorf("credential = %v", cred)
	}
	// The gateway rejects a bearer credential with no header name.
	bearer := f.profiles[name+"-1"].GetCredentials()[0]
	if bearer.GetAuthStyle() != "bearer" || bearer.GetHeaderName() != "Authorization" {
		t.Errorf("bearer credential = %v", bearer)
	}
	ep := prof.GetEndpoints()[0]
	if ep.GetHost() != "api.anthropic.com" || ep.GetPort() != 443 || ep.GetProtocol() != "rest" ||
		ep.GetAccess().String() != "NETWORK_ACCESS_PRESET_READ_WRITE" ||
		ep.GetEnforcement().String() != "NETWORK_ENFORCEMENT_MODE_ENFORCE" {
		t.Errorf("endpoint = %v", ep)
	}
	if ep.GetRequestBodyCredentialRewrite() {
		t.Error("request-body credential rewrite must be off")
	}
	if prof.GetBinaries()[0].GetPath() != "/agent-executor" {
		t.Errorf("binaries = %v", prof.GetBinaries())
	}
	if prof.GetAnnotations()[createdAtAnnotation] == "" {
		t.Error("profile has no creation annotation")
	}

	prov := f.providers[name+"-0"]
	if prov == nil || prov.GetType() != name+"-0" || prov.GetCredentials()["OF_CRED_0"] != "sk-secret" ||
		prov.GetProfileWorkspace() != "team-a" {
		t.Errorf("provider = %v", prov)
	}
	if !slices.Equal(p.Handle.Providers, []string{name + "-0", name + "-1"}) ||
		!slices.Equal(p.Handle.Profiles, []string{name + "-0", name + "-1"}) {
		t.Errorf("handle = %v", p.Handle)
	}
}

func TestPrepareRejectsBadCredential(t *testing.T) {
	o := startFake(t, newFakeGateway())
	bad := llmCredential()
	bad.HeaderName = ""
	p, err := o.Prepare(testContext(t), PrepareRequest{Workspace: "team-a", Credentials: []Credential{bad}})
	if err == nil {
		t.Fatal("want error for header style with no header name")
	}
	if p == nil || p.Handle == nil {
		t.Fatal("want a handle to clean up after a failed Prepare")
	}
}

func TestRunForwardsRequestOnce(t *testing.T) {
	f := newFakeGateway()
	f.unhealthy = 2
	f.handler = func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"echo":` + string(body) + `,"path":"` + r.URL.Path + `"}`))
	}
	o := startFake(t, f)
	ctx := testContext(t)

	p, err := o.Prepare(ctx, PrepareRequest{
		Workspace:   "team-a",
		Credentials: []Credential{llmCredential()},
		Hosts:       []Endpoint{{Host: "pypi.org", Port: 443, Access: AccessReadOnly}},
	})
	if err != nil {
		t.Fatal(err)
	}
	ready := 0
	resp, err := o.Run(ctx, p.Handle, RunRequest{Path: "/api/exec", ContentType: "application/json", Body: []byte(`{"x":1}`),
		OnReady: func() { ready++ }})
	if err != nil {
		t.Fatal(err)
	}
	if ready != 1 {
		t.Errorf("OnReady calls = %d, want 1", ready)
	}
	if resp.StatusCode != http.StatusOK || string(resp.Body) != `{"echo":{"x":1},"path":"/api/exec"}` ||
		resp.ContentType != "application/json" {
		t.Errorf("response = %d %s %s", resp.StatusCode, resp.ContentType, resp.Body)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.posts != 1 {
		t.Errorf("posts = %d, want 1", f.posts)
	}
	if len(f.execs) != 1 || !slices.Equal(f.execs[0], []string{"/agent-executor", "--standalone"}) {
		t.Errorf("execs = %v", f.execs)
	}
	spec := f.created[0].GetSpec()
	if spec.GetTemplate().GetImage() != "executor:test" || !slices.Equal(spec.GetProviders(), p.Handle.Providers) {
		t.Errorf("spec = %v", spec)
	}
	// The sandbox may read the executor's directory, which OpenShell's default policy omits.
	if fs := spec.GetPolicy().GetFilesystem(); !slices.Contains(fs.GetReadOnly(), "/") ||
		!slices.Contains(fs.GetReadOnly(), "/usr") || !slices.Contains(fs.GetReadWrite(), "/tmp") {
		t.Errorf("filesystem policy = %v", fs)
	}
	rule := spec.GetPolicy().GetNetworkPolicies()["hosts"]
	if len(rule.GetEndpoints()) != 1 || rule.GetEndpoints()[0].GetHost() != "pypi.org" ||
		rule.GetEndpoints()[0].GetAccess().String() != "NETWORK_ACCESS_PRESET_READ_ONLY" ||
		rule.GetBinaries()[0].GetPath() != "/agent-executor" {
		t.Errorf("policy rule = %v", rule)
	}
}

func TestRunDoesNotResendAfterFailure(t *testing.T) {
	f := newFakeGateway()
	f.failSend = true
	o := startFake(t, f)
	ctx := testContext(t)
	p, err := o.Prepare(ctx, PrepareRequest{Workspace: "team-a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := o.Run(ctx, p.Handle, RunRequest{Path: "/api/exec", Body: []byte("{}")}); err == nil {
		t.Fatal("want error when the connection drops")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.posts != 1 {
		t.Errorf("posts = %d, want exactly 1", f.posts)
	}
}

func TestRunReportsExecutorExit(t *testing.T) {
	f := newFakeGateway()
	f.exitAt = 2
	f.unhealthy = 1 << 30
	o := startFake(t, f)
	ctx := testContext(t)
	p, err := o.Prepare(ctx, PrepareRequest{Workspace: "team-a"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = o.Run(ctx, p.Handle, RunRequest{Path: "/api/exec"})
	if err == nil || !strings.Contains(err.Error(), "exited with code 2") || !strings.Contains(err.Error(), "bad flag") {
		t.Fatalf("err = %v", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.posts != 0 {
		t.Errorf("posts = %d, want 0", f.posts)
	}
}

func TestCleanupDeletesEverything(t *testing.T) {
	f := newFakeGateway()
	f.handler = func(w http.ResponseWriter, _ *http.Request) {}
	o := startFake(t, f)
	ctx := testContext(t)
	p, err := o.Prepare(ctx, PrepareRequest{Workspace: "team-a", Credentials: []Credential{llmCredential()}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := o.Run(ctx, p.Handle, RunRequest{Path: "/api/exec"}); err != nil {
		t.Fatal(err)
	}
	if err := o.Cleanup(ctx, p.Handle); err != nil {
		t.Fatal(err)
	}
	// A second Cleanup finds nothing and still succeeds.
	if err := o.Cleanup(ctx, p.Handle); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.sandboxes)+len(f.providers)+len(f.profiles) != 0 {
		t.Errorf("left behind: %v %v %v", f.sandboxes, f.providers, f.profiles)
	}
	name := p.Handle.Sandbox
	want := []string{"sandbox/" + name, "provider/" + name + "-0", "profile/" + name + "-0"}
	if !slices.Equal(f.deleted[:3], want) {
		t.Errorf("delete order = %v, want %v", f.deleted[:3], want)
	}
}

func TestListOrphans(t *testing.T) {
	f := newFakeGateway()
	o := startFake(t, f)
	now := time.Now()
	o.now = func() time.Time { return now }
	old := now.Add(-SandboxMaxAge - time.Minute)
	recent := now.Add(-time.Minute)
	stale := now.Add(-OrphanMinAge - time.Minute)

	addSandbox := func(name string, created time.Time) {
		f.sandboxes[name] = &pb.Sandbox{Metadata: meta(name, created), Status: &pb.SandboxStatus{}}
	}
	addProvider := func(name string, created time.Time) {
		f.providers[name] = &dm.Provider{Metadata: meta(name, created)}
	}
	addProfile := func(id string, created time.Time) {
		f.profiles[id] = &pb.ProviderProfile{Id: id, Annotations: map[string]string{createdAtAnnotation: created.UTC().Format(time.RFC3339)}}
	}
	const (
		expired = "of-0000000000000001" // sandbox past the exec timeout
		running = "of-0000000000000002" // sandbox within the exec timeout
		gone    = "of-0000000000000003" // sandbox deleted, resources stale
		setup   = "of-0000000000000004" // no sandbox yet, resources recent
	)
	addSandbox(expired, old)
	addProvider(expired+"-0", old)
	addProfile(expired+"-0", old)
	addSandbox(running, recent)
	addProvider(running+"-0", stale)
	addProfile(running+"-0", stale)
	addProvider(gone+"-0", stale)
	addProfile(gone+"-0", stale)
	addProvider(setup+"-0", recent)
	addProfile(setup+"-0", recent)
	addSandbox("user-sandbox", old)
	addProvider("anthropic", old)
	addProfile("github", old)

	hs, err := o.ListOrphans(testContext(t), "team-a")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]*Handle{}
	for _, h := range hs {
		key := h.Sandbox
		if key == "" && len(h.Providers) > 0 {
			key = strings.TrimSuffix(h.Providers[0], "-0")
		}
		got[key] = h
	}
	if len(got) != 2 {
		t.Fatalf("orphans = %v, want %s and %s", hs, expired, gone)
	}
	if h := got[expired]; h == nil || !slices.Equal(h.Providers, []string{expired + "-0"}) ||
		!slices.Equal(h.Profiles, []string{expired + "-0"}) || h.Workspace != "team-a" {
		t.Errorf("expired = %v", h)
	}
	if h := got[gone]; h == nil || h.Sandbox != "" || !slices.Equal(h.Providers, []string{gone + "-0"}) ||
		!slices.Equal(h.Profiles, []string{gone + "-0"}) {
		t.Errorf("gone = %v", h)
	}
}

func TestVersion(t *testing.T) {
	o := startFake(t, newFakeGateway())
	v, err := o.Version(testContext(t))
	if err != nil || v != "0.1.10" {
		t.Fatalf("version = %q, %v", v, err)
	}
}
