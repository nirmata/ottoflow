/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package sandbox

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	osv1 "github.com/ai-openshell/sdk-go/openshell/v1"
)

const (
	// SandboxMaxAge is the runner's exec timeout; an older step-scoped
	// sandbox has no caller left.
	SandboxMaxAge = 30 * time.Minute
	// OrphanMinAge keeps providers and profiles of a dispatch still in setup
	// away from the reaper.
	OrphanMinAge = 5 * time.Minute

	// maxSandboxName is OpenShell's sandbox name limit.
	maxSandboxName      = 19
	createdAtAnnotation = "ottoflow.nirmata.io/created-at"
	healthzPath         = "/healthz"
	stderrTail          = 4096
)

// OpenShellConfig configures the sandboxes OpenShell creates.
type OpenShellConfig struct {
	// Image is the executor image every sandbox runs.
	Image string
	// Command starts the standalone executor in the sandbox.
	Command []string
	// Port is the executor's HTTP port on the sandbox loopback.
	Port uint32
	// Binaries are the executable paths allowed to use credentials and hosts.
	Binaries []string
	// PollInterval paces readiness polling. Zero means 500ms.
	PollInterval time.Duration
}

// OpenShell implements Backend over an OpenShell gateway.
type OpenShell struct {
	client osv1.ClientInterface
	cfg    OpenShellConfig
	now    func() time.Time
}

var _ Backend = (*OpenShell)(nil)

// NewOpenShell returns a Backend that uses client.
func NewOpenShell(client osv1.ClientInterface, cfg OpenShellConfig) (*OpenShell, error) {
	if cfg.Image == "" || len(cfg.Command) == 0 || cfg.Port == 0 {
		return nil, errors.New("openshell: image, command, and port are required")
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 500 * time.Millisecond
	}
	return &OpenShell{client: client, cfg: cfg, now: time.Now}, nil
}

// Version returns the OpenShell gateway version from its health RPC.
func (o *OpenShell) Version(ctx context.Context) (string, error) {
	res, err := o.client.Health().Check(ctx)
	if err != nil {
		return "", fmt.Errorf("openshell health: %w", err)
	}
	return res.Version, nil
}

// newSandboxName returns NamePrefix followed by random hex, at OpenShell's
// length limit.
func newSandboxName() (string, error) {
	b := make([]byte, (maxSandboxName-len(NamePrefix))/2)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return NamePrefix + hex.EncodeToString(b), nil
}

// Prepare imports one profile and creates one provider per credential, named
// after the sandbox Run creates later.
func (o *OpenShell) Prepare(ctx context.Context, req PrepareRequest) (*Prepared, error) {
	if req.Workspace == "" {
		return nil, errors.New("openshell: workspace is required")
	}
	name, err := newSandboxName()
	if err != nil {
		return nil, fmt.Errorf("openshell: sandbox name: %w", err)
	}
	h := &Handle{Workspace: req.Workspace, Sandbox: name, Hosts: req.Hosts}
	out := &Prepared{Handle: h, Placeholders: map[string]string{}}
	for i, c := range req.Credentials {
		if _, dup := out.Placeholders[c.Key]; dup {
			return out, fmt.Errorf("openshell: duplicate credential key %q", c.Key)
		}
		id := name + "-" + strconv.Itoa(i)
		env := "OF_CRED_" + strconv.Itoa(i)
		profile, err := o.profile(id, env, c)
		if err != nil {
			return out, err
		}
		h.Profiles = append(h.Profiles, id)
		res, err := o.client.Providers().Profiles().Import(ctx, req.Workspace,
			[]osv1.ProfileImportItem{{Profile: profile}})
		if err != nil {
			return out, fmt.Errorf("openshell: import profile %s: %w", id, err)
		}
		if !res.Imported {
			return out, fmt.Errorf("openshell: import profile %s: %s", id, diagnostics(res.Diagnostics))
		}
		h.Providers = append(h.Providers, id)
		_, err = o.client.Providers().Create(ctx, req.Workspace, &osv1.Provider{
			Name: id,
			Type: id,
			Spec: osv1.ProviderSpec{
				Credentials:      map[string]string{env: c.Value},
				ProfileWorkspace: req.Workspace,
			},
		})
		if err != nil {
			return out, fmt.Errorf("openshell: create provider %s: %w", id, err)
		}
		// The sandbox environment holds the proxy's placeholder for the credential, whose form
		// carries a per-sandbox revision, so the executor reads it from there.
		out.Placeholders[c.Key] = EnvRef(env)
	}
	return out, nil
}

func (o *OpenShell) profile(id, env string, c Credential) (osv1.ProviderProfile, error) {
	header := c.HeaderName
	switch c.AuthStyle {
	case AuthBearer:
		// OpenShell requires the header name for bearer credentials too.
		header = "Authorization"
	case AuthHeader:
		if c.HeaderName == "" {
			return osv1.ProviderProfile{}, fmt.Errorf("openshell: credential %q: header name is required", c.Key)
		}
	default:
		return osv1.ProviderProfile{}, fmt.Errorf("openshell: credential %q: unsupported auth style %q", c.Key, c.AuthStyle)
	}
	if len(c.Endpoints) == 0 {
		return osv1.ProviderProfile{}, fmt.Errorf("openshell: credential %q: no endpoints", c.Key)
	}
	eps := make([]osv1.NetworkEndpoint, 0, len(c.Endpoints))
	for _, ep := range c.Endpoints {
		nep, err := networkEndpoint(ep)
		if err != nil {
			return osv1.ProviderProfile{}, fmt.Errorf("openshell: credential %q: %w", c.Key, err)
		}
		eps = append(eps, nep)
	}
	return osv1.ProviderProfile{
		ID:          id,
		DisplayName: id,
		Category:    osv1.ProfileCategoryOther,
		Credentials: []osv1.ProfileCredential{{
			Name:       env,
			EnvVars:    []string{env},
			Required:   true,
			AuthStyle:  string(c.AuthStyle),
			HeaderName: header,
		}},
		Endpoints:   eps,
		Binaries:    o.binaries(),
		Annotations: map[string]string{createdAtAnnotation: o.now().UTC().Format(time.RFC3339)},
	}, nil
}

// networkEndpoint returns an L7-enforced REST endpoint. Request-body
// credential rewrite stays off, so a placeholder a tool puts in a prompt
// reaches the upstream as the placeholder, not the secret.
func networkEndpoint(ep Endpoint) (osv1.NetworkEndpoint, error) {
	var access osv1.NetworkAccessPreset
	switch ep.Access {
	case AccessReadOnly:
		access = osv1.NetworkAccessPresetReadOnly
	case AccessReadWrite:
		access = osv1.NetworkAccessPresetReadWrite
	case AccessFull:
		access = osv1.NetworkAccessPresetFull
	default:
		return osv1.NetworkEndpoint{}, fmt.Errorf("endpoint %s: unsupported access %q", ep.Host, ep.Access)
	}
	if ep.Host == "" || ep.Port == 0 {
		return osv1.NetworkEndpoint{}, errors.New("endpoint host and port are required")
	}
	return osv1.NetworkEndpoint{
		Host:                         ep.Host,
		Port:                         ep.Port,
		Protocol:                     "rest",
		Enforcement:                  osv1.NetworkEnforcementModeEnforce,
		Access:                       access,
		RequestBodyCredentialRewrite: false,
	}, nil
}

func (o *OpenShell) binaries() []osv1.NetworkBinary {
	out := make([]osv1.NetworkBinary, 0, len(o.cfg.Binaries))
	for _, b := range o.cfg.Binaries {
		out = append(out, osv1.NetworkBinary{Path: b})
	}
	return out
}

func diagnostics(ds []osv1.ProfileDiagnostic) string {
	if len(ds) == 0 {
		return "not imported"
	}
	msgs := make([]string, 0, len(ds))
	for _, d := range ds {
		msgs = append(msgs, fmt.Sprintf("%s %s: %s", d.Severity, d.Field, d.Message))
	}
	return strings.Join(msgs, "; ")
}

// Run creates the sandbox, waits for it, starts the executor with
// ExecSandbox, waits for its health endpoint, and POSTs req once through
// ForwardTcp.
func (o *OpenShell) Run(ctx context.Context, h *Handle, req RunRequest) (*RunResponse, error) {
	if h == nil || h.Sandbox == "" {
		return nil, errors.New("openshell: handle has no sandbox")
	}
	spec := &osv1.SandboxSpec{
		Template:  &osv1.SandboxTemplate{Image: o.cfg.Image},
		Providers: h.Providers,
		Policy: &osv1.SandboxPolicy{
			Filesystem: o.filesystemPolicy(),
			Landlock:   &osv1.LandlockPolicy{Compatibility: "best_effort"},
		},
	}
	if len(h.Hosts) > 0 {
		rule := osv1.NetworkPolicyRule{Name: "hosts", Binaries: o.policyBinaries()}
		for _, ep := range h.Hosts {
			nep, err := networkEndpoint(ep)
			if err != nil {
				return nil, fmt.Errorf("openshell: sandbox policy: %w", err)
			}
			rule.Endpoints = append(rule.Endpoints, nep)
		}
		spec.Policy.NetworkPolicies = map[string]osv1.NetworkPolicyRule{"hosts": rule}
	}
	if _, err := o.client.Sandboxes().Create(ctx, h.Workspace, h.Sandbox, spec); err != nil {
		return nil, fmt.Errorf("openshell: create sandbox %s: %w", h.Sandbox, err)
	}
	if _, err := o.client.Sandboxes().WaitReady(ctx, h.Workspace, h.Sandbox,
		osv1.WaitOptions{PollInterval: o.cfg.PollInterval}); err != nil {
		return nil, fmt.Errorf("openshell: wait for sandbox %s: %w", h.Sandbox, err)
	}
	if req.OnReady != nil {
		req.OnReady()
	}

	execCtx, cancelExec := context.WithCancel(ctx)
	defer cancelExec()
	stream, err := o.client.Exec().Stream(execCtx, h.Workspace, h.Sandbox, o.cfg.Command)
	if err != nil {
		return nil, fmt.Errorf("openshell: start executor in %s: %w", h.Sandbox, err)
	}
	proc := watchProcess(stream)
	defer func() { _ = stream.Close() }()

	if err := o.waitHealthy(ctx, h, proc); err != nil {
		return nil, err
	}
	resp, err := o.roundTrip(ctx, h, http.MethodPost, req.Path, req.ContentType, req.Body)
	if err != nil {
		return nil, fmt.Errorf("openshell: forward request to %s: %w", h.Sandbox, err)
	}
	return resp, nil
}

// filesystemPolicy is OpenShell's default filesystem policy plus read access to the directory
// of the command, which the default denies when the image keeps it elsewhere (ko uses /ko-app).
func (o *OpenShell) filesystemPolicy() *osv1.FilesystemPolicy {
	readOnly := []string{"/bin", "/usr", "/lib", "/proc", "/dev/urandom", "/etc", "/var/log"}
	if dir := path.Dir(o.cfg.Command[0]); !slices.Contains(readOnly, dir) {
		readOnly = append(readOnly, dir)
	}
	return &osv1.FilesystemPolicy{
		IncludeWorkdir: true,
		ReadOnly:       readOnly,
		ReadWrite:      []string{"/tmp", "/dev/null"},
	}
}

func (o *OpenShell) policyBinaries() []osv1.PolicyNetworkBinary {
	out := make([]osv1.PolicyNetworkBinary, 0, len(o.cfg.Binaries))
	for _, b := range o.cfg.Binaries {
		out = append(out, osv1.PolicyNetworkBinary{Path: b})
	}
	return out
}

// process tracks the executor started with ExecSandbox.
type process struct {
	done   chan struct{}
	mu     sync.Mutex
	exit   int
	err    error
	stderr []byte
}

func watchProcess(stream osv1.ExecStream) *process {
	p := &process{done: make(chan struct{})}
	go func() {
		defer close(p.done)
		for {
			chunk, err := stream.Next()
			if err != nil {
				code, exitErr := stream.ExitCode()
				p.mu.Lock()
				p.exit = code
				if !errors.Is(err, io.EOF) {
					p.err = err
				} else {
					p.err = exitErr
				}
				p.mu.Unlock()
				return
			}
			if chunk != nil && chunk.Stream == osv1.StreamStderr {
				p.mu.Lock()
				p.stderr = append(p.stderr, chunk.Data...)
				if len(p.stderr) > stderrTail {
					p.stderr = p.stderr[len(p.stderr)-stderrTail:]
				}
				p.mu.Unlock()
			}
		}
	}()
	return p
}

func (p *process) exitError() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	msg := fmt.Sprintf("executor exited with code %d", p.exit)
	if p.err != nil {
		msg += ": " + p.err.Error()
	}
	if s := strings.TrimSpace(string(p.stderr)); s != "" {
		msg += ": " + s
	}
	return errors.New(msg)
}

// waitHealthy polls the executor's health endpoint. A failed probe is safe to
// repeat, unlike the request Run forwards.
func (o *OpenShell) waitHealthy(ctx context.Context, h *Handle, proc *process) error {
	ticker := time.NewTicker(o.cfg.PollInterval)
	defer ticker.Stop()
	for {
		resp, err := o.roundTrip(ctx, h, http.MethodGet, healthzPath, "", nil)
		if err == nil && resp.StatusCode == http.StatusOK {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("openshell: wait for executor in %s: %w", h.Sandbox, ctx.Err())
		case <-proc.done:
			return fmt.Errorf("openshell: executor in %s: %w", h.Sandbox, proc.exitError())
		case <-ticker.C:
		}
	}
}

// roundTrip sends one HTTP/1.1 request over a new ForwardTcp stream.
func (o *OpenShell) roundTrip(ctx context.Context, h *Handle, method, path, contentType string, body []byte) (*RunResponse, error) {
	conn, err := o.client.TCP().Forward(ctx, h.Workspace, h.Sandbox, o.cfg.Port)
	if err != nil {
		return nil, err
	}
	var closeOnce sync.Once
	closeConn := func() { closeOnce.Do(func() { _ = conn.Close() }) }
	defer closeConn()
	stop := context.AfterFunc(ctx, closeConn)
	defer stop()

	req, err := http.NewRequestWithContext(ctx, method, "http://127.0.0.1"+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Close = true
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if err := req.Write(conn); err != nil {
		return nil, err
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	return &RunResponse{StatusCode: resp.StatusCode, ContentType: resp.Header.Get("Content-Type"), Body: b}, nil
}

// Cleanup deletes the sandbox, then its providers, then their profiles.
func (o *OpenShell) Cleanup(ctx context.Context, h *Handle) error {
	if h == nil {
		return nil
	}
	missingOK := osv1.DeleteOptions{AllowMissing: true}
	var errs []error
	if h.Sandbox != "" {
		if _, err := o.client.Sandboxes().Delete(ctx, h.Workspace, h.Sandbox, missingOK); err != nil {
			errs = append(errs, fmt.Errorf("delete sandbox %s: %w", h.Sandbox, err))
		}
	}
	for _, p := range h.Providers {
		if _, err := o.client.Providers().Delete(ctx, h.Workspace, p, missingOK); err != nil {
			errs = append(errs, fmt.Errorf("delete provider %s: %w", p, err))
		}
	}
	for _, p := range h.Profiles {
		if _, err := o.client.Providers().Profiles().Delete(ctx, h.Workspace, p, missingOK); err != nil {
			errs = append(errs, fmt.Errorf("delete profile %s: %w", p, err))
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("openshell: cleanup: %w", errors.Join(errs...))
	}
	return nil
}

// ListOrphans groups prefixed objects in workspace by the sandbox they were
// created for, and returns the groups the reaper may delete.
func (o *OpenShell) ListOrphans(ctx context.Context, workspace string) ([]*Handle, error) {
	now := o.now()
	sandboxes, err := o.client.Sandboxes().ListAll(ctx, workspace)
	if err != nil {
		return nil, fmt.Errorf("openshell: list sandboxes: %w", err)
	}
	providers, err := o.client.Providers().ListAll(ctx, workspace)
	if err != nil {
		return nil, fmt.Errorf("openshell: list providers: %w", err)
	}
	profiles, err := o.client.Providers().Profiles().ListAll(ctx, workspace)
	if err != nil {
		return nil, fmt.Errorf("openshell: list profiles: %w", err)
	}

	groups := map[string]*Handle{}
	var order []string
	group := func(sandbox string) *Handle {
		g, ok := groups[sandbox]
		if !ok {
			g = &Handle{Workspace: workspace}
			groups[sandbox] = g
			order = append(order, sandbox)
		}
		return g
	}
	live := map[string]bool{}
	for _, s := range sandboxes {
		if !isSandboxName(s.Name) {
			continue
		}
		live[s.Name] = true
		if now.Sub(s.CreatedAt) > SandboxMaxAge {
			group(s.Name).Sandbox = s.Name
		}
	}
	for _, p := range providers {
		owner, ok := ownerSandbox(p.Name)
		if !ok {
			continue
		}
		expired := live[owner] && groups[owner] != nil
		gone := !live[owner] && now.Sub(p.CreatedAt) > OrphanMinAge
		if expired || gone {
			g := group(owner)
			g.Providers = append(g.Providers, p.Name)
		}
	}
	for _, p := range profiles {
		owner, ok := ownerSandbox(p.ID)
		if !ok {
			continue
		}
		expired := live[owner] && groups[owner] != nil
		gone := !live[owner] && profileAge(p, now) > OrphanMinAge
		if expired || gone {
			g := group(owner)
			g.Profiles = append(g.Profiles, p.ID)
		}
	}
	out := make([]*Handle, 0, len(order))
	for _, k := range order {
		out = append(out, groups[k])
	}
	return out, nil
}

func isSandboxName(name string) bool {
	return len(name) == maxSandboxName && strings.HasPrefix(name, NamePrefix)
}

// ownerSandbox returns the sandbox name a provider or profile was created for.
func ownerSandbox(name string) (string, bool) {
	i := strings.LastIndexByte(name, '-')
	if i < 0 || !isSandboxName(name[:i]) {
		return "", false
	}
	return name[:i], true
}

// profileAge reads the creation time Prepare stores in an annotation, since
// profiles carry no creation timestamp. A profile without one counts as old.
func profileAge(p *osv1.ProviderProfile, now time.Time) time.Duration {
	t, err := time.Parse(time.RFC3339, p.Annotations[createdAtAnnotation])
	if err != nil {
		return OrphanMinAge + time.Nanosecond
	}
	return now.Sub(t)
}
