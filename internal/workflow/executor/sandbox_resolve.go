/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package executor

import (
	"context"
	"encoding/base64"
	"fmt"
	"maps"
	"net/url"
	"path"
	"strconv"
	"strings"

	"github.com/GoogleCloudPlatform/kubectl-ai/pkg/mcp"
	"sigs.k8s.io/controller-runtime/pkg/client"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
	"github.com/nirmata/ottoflow/internal/agent"
	"github.com/nirmata/ottoflow/internal/agent/sandbox"
)

// sandboxLLMEndpoint is where a provider's LLM client sends its API key, and how.
type sandboxLLMEndpoint struct {
	host string
	// header names the API-key header; empty means "Authorization: Bearer".
	header string
}

// sandboxLLMEndpoints lists the providers sandbox mode supports, at their default endpoints.
var sandboxLLMEndpoints = map[string]sandboxLLMEndpoint{
	"openai":    {host: "api.openai.com"},
	"anthropic": {host: "api.anthropic.com", header: "x-api-key"},
	"google":    {host: "generativelanguage.googleapis.com", header: "x-goog-api-key"},
	"gemini":    {host: "generativelanguage.googleapis.com", header: "x-goog-api-key"},
}

// mockProvider is the test-only provider that answers in-process; see agent.SetMockLLMEnabled.
const mockProvider = "mock"

// sandboxLLMEnvTokens are the X-LLM-Env keys that hold per-run credentials for the nirmata
// provider. They go to NIRMATA_URL's host as bearer tokens.
var sandboxLLMEnvTokens = []string{"NIRMATA_LLM_TOKEN", "NIRMATA_LLM_SERVICEACCOUNT_TOKEN", "NIRMATA_LLM_APIKEY"}

// sandboxRegistries are the package registries stdio MCP servers reach, by launcher.
var sandboxRegistries = map[string][]string{
	"uvx": {"pypi.org", "files.pythonhosted.org"},
	"npx": {"registry.npmjs.org"},
}

// sandboxRequest is a resolved request whose credentials still hold real values. Placeholders
// from Prepare replace them before the request leaves the gateway.
type sandboxRequest struct {
	req   ResolvedExecRequest
	creds []sandbox.Credential
	hosts []sandbox.Endpoint
	set   map[string]func(placeholder string)
}

func (s *sandboxRequest) addCredential(c sandbox.Credential, set func(string)) {
	s.creds = append(s.creds, c)
	s.set[c.Key] = set
}

// applyPlaceholders puts the placeholder for every credential into the request.
func (s *sandboxRequest) applyPlaceholders(placeholders map[string]string) error {
	for key, set := range s.set {
		ph, ok := placeholders[key]
		if !ok || ph == "" {
			return fmt.Errorf("no placeholder for credential %q", key)
		}
		set(ph)
	}
	return nil
}

// resolveSandboxRequest builds the resolved request for agentCRD, with each credential split out
// as a sandbox.Credential, and the hosts the sandbox may reach with no credential.
func resolveSandboxRequest(
	ctx context.Context,
	k8sClient client.Client,
	llmAPIKey func(provider string) (string, error),
	agentCRD *ottoflowv1alpha1.Agent,
	req ExecRequest,
	llmEnv map[string]string,
) (*sandboxRequest, error) {
	a := agentCRD.DeepCopy()
	// The sandbox runs the Agent as in service mode; RoutingAgentExecutor refuses sandbox mode.
	a.Spec.ExecutionMode = ""
	s := &sandboxRequest{
		req: ResolvedExecRequest{ExecRequest: req, Agent: a, LLMEnv: maps.Clone(llmEnv)},
		set: map[string]func(string){},
	}
	if err := s.resolveLLM(llmAPIKey); err != nil {
		return nil, err
	}
	if err := s.resolveMCPServers(ctx, k8sClient); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *sandboxRequest) resolveLLM(llmAPIKey func(string) (string, error)) error {
	a := s.req.Agent
	if ep := a.Spec.Config["endpoint"]; ep != "" {
		return fmt.Errorf("spec.config.endpoint is not supported in sandbox mode yet")
	}
	provider := a.Spec.ModelProvider
	if provider == "" || provider == nirmataProvider {
		return s.resolveLLMEnvTokens()
	}
	if provider == mockProvider {
		// The mock answers in-process, so it needs no credential or egress.
		return nil
	}
	ep, ok := sandboxLLMEndpoints[provider]
	if !ok {
		return fmt.Errorf("modelProvider %q is not supported in sandbox mode", provider)
	}
	key, err := llmAPIKey(provider)
	if err != nil {
		return fmt.Errorf("reading the LLM API key: %w", err)
	}
	if key == "" {
		return fmt.Errorf("no LLM API key is configured for modelProvider %q", provider)
	}
	c := sandbox.Credential{
		Key:       "llm",
		Value:     key,
		AuthStyle: sandbox.AuthBearer,
		Endpoints: []sandbox.Endpoint{{Host: ep.host, Port: 443, Access: sandbox.AccessReadWrite}},
	}
	if ep.header != "" {
		c.AuthStyle, c.HeaderName = sandbox.AuthHeader, ep.header
	}
	s.addCredential(c, func(ph string) { s.req.LLMAPIKey = ph })
	return nil
}

// resolveLLMEnvTokens turns the per-run tokens from X-LLM-Env into credentials bound to
// NIRMATA_URL's host.
func (s *sandboxRequest) resolveLLMEnvTokens() error {
	var host string
	var port uint32
	for _, k := range sandboxLLMEnvTokens {
		v := s.req.LLMEnv[k]
		if v == "" {
			continue
		}
		if host == "" {
			var err error
			if host, port, err = hostPort(s.req.LLMEnv["NIRMATA_URL"]); err != nil {
				return fmt.Errorf("NIRMATA_URL: %w", err)
			}
		}
		s.addCredential(sandbox.Credential{
			Key:       "llm-env:" + k,
			Value:     v,
			AuthStyle: sandbox.AuthBearer,
			Endpoints: []sandbox.Endpoint{{Host: host, Port: port, Access: sandbox.AccessReadWrite}},
		}, func(ph string) { s.req.LLMEnv[k] = ph })
	}
	return nil
}

// resolveMCPServers resolves each MCPServer the Agent's mcpTools name, as service mode does,
// and swaps static auth for credentials.
func (s *sandboxRequest) resolveMCPServers(ctx context.Context, k8sClient client.Client) error {
	a := s.req.Agent
	for _, ref := range a.Spec.MCPTools {
		name, _, _ := strings.Cut(strings.TrimSpace(ref), ":")
		if name == "" {
			continue
		}
		if _, done := s.req.MCPServers[name]; done {
			continue
		}
		srv := &ottoflowv1alpha1.MCPServer{}
		if err := k8sClient.Get(ctx, client.ObjectKey{Namespace: a.Namespace, Name: name}, srv); err != nil {
			return fmt.Errorf("MCPServer %s/%s: %w", a.Namespace, name, err)
		}
		cfg, err := agent.BuildMCPClientConfig(ctx, k8sClient, srv)
		if err != nil {
			return fmt.Errorf("MCPServer %s/%s: %w", a.Namespace, name, err)
		}
		if cfg.URL == "" {
			s.addRegistries(cfg.Command)
		} else if err := s.addRemoteServer(name, &cfg); err != nil {
			return fmt.Errorf("MCPServer %s/%s: %w", a.Namespace, name, err)
		}
		if s.req.MCPServers == nil {
			s.req.MCPServers = map[string]mcp.ClientConfig{}
		}
		s.req.MCPServers[name] = cfg
	}
	return nil
}

// addRemoteServer adds the server's host as a credential endpoint or a plain host. The config
// gets placeholders once Prepare returns them.
func (s *sandboxRequest) addRemoteServer(name string, cfg *mcp.ClientConfig) error {
	host, port, err := hostPort(cfg.URL)
	if err != nil {
		return err
	}
	ep := sandbox.Endpoint{Host: host, Port: port, Access: sandbox.AccessReadWrite}
	if cfg.OAuthConfig != nil {
		return fmt.Errorf("oauth2 auth is not supported in sandbox mode yet")
	}
	auth := cfg.Auth
	if auth == nil || auth.Type == "" || auth.Type == "none" {
		s.hosts = append(s.hosts, ep)
		return nil
	}
	c := sandbox.Credential{Key: "mcp:" + name, Endpoints: []sandbox.Endpoint{ep}}
	var set func(string)
	switch auth.Type {
	case "bearer":
		c.AuthStyle, c.Value = sandbox.AuthBearer, auth.Token
		set = func(ph string) { s.req.MCPServers[name].Auth.Token = ph }
	case "api-key":
		header := auth.HeaderName
		if header == "" {
			header = "X-Api-Key"
		}
		c.AuthStyle, c.HeaderName, c.Value = sandbox.AuthHeader, header, auth.ApiKey
		set = func(ph string) {
			a := s.req.MCPServers[name].Auth
			a.ApiKey, a.Token = ph, ph
		}
	case "basic":
		// The client base64-encodes basic credentials, which would hide a placeholder, so send
		// the whole header value as the credential instead.
		c.AuthStyle, c.HeaderName = sandbox.AuthHeader, "Authorization"
		c.Value = "Basic " + base64.StdEncoding.EncodeToString([]byte(auth.Username+":"+auth.Password))
		cfg.Auth = nil
		cfg.Headers = maps.Clone(cfg.Headers)
		set = func(ph string) {
			cfg := s.req.MCPServers[name]
			if cfg.Headers == nil {
				cfg.Headers = map[string]string{}
			}
			cfg.Headers["Authorization"] = ph
			s.req.MCPServers[name] = cfg
		}
	default:
		return fmt.Errorf("auth type %q is not supported in sandbox mode", auth.Type)
	}
	s.addCredential(c, set)
	return nil
}

func (s *sandboxRequest) addRegistries(command string) {
	for _, h := range sandboxRegistries[path.Base(command)] {
		s.hosts = append(s.hosts, sandbox.Endpoint{Host: h, Port: 443, Access: sandbox.AccessReadOnly})
	}
}

// hostPort returns the host and port of an absolute http or https URL.
func hostPort(raw string) (string, uint32, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", 0, err
	}
	if u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return "", 0, fmt.Errorf("%q is not an absolute http or https URL", raw)
	}
	if p := u.Port(); p != "" {
		n, err := strconv.ParseUint(p, 10, 16)
		if err != nil {
			return "", 0, fmt.Errorf("%q: invalid port", raw)
		}
		return u.Hostname(), uint32(n), nil
	}
	if u.Scheme == "http" {
		return u.Hostname(), 80, nil
	}
	return u.Hostname(), 443, nil
}
