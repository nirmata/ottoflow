/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

// Package sandbox runs one agent execution in an isolated sandbox. The
// Backend interface keeps callers free of any sandbox provider's types, and
// OpenShell implements it over the OpenShell gateway.
package sandbox

import (
	"context"
	"fmt"
)

// NamePrefix starts the name of every step-scoped sandbox, and of the
// providers and profiles created for it, so the reaper can find them.
const NamePrefix = "of-"

// Access is the HTTP method preset a sandbox gets for an endpoint.
type Access string

const (
	// AccessReadOnly allows GET, HEAD, and OPTIONS.
	AccessReadOnly Access = "read-only"
	// AccessReadWrite also allows POST, PUT, and PATCH.
	AccessReadWrite Access = "read-write"
	// AccessFull allows every method.
	AccessFull Access = "full"
)

// AuthStyle is how a credential is placed on outbound requests.
type AuthStyle string

const (
	// AuthBearer sends the credential as "Authorization: Bearer <value>".
	AuthBearer AuthStyle = "bearer"
	// AuthHeader sends the credential as the value of Credential.HeaderName.
	AuthHeader AuthStyle = "header"
)

// Endpoint is a host and port the sandbox may reach.
type Endpoint struct {
	Host   string
	Port   uint32
	Access Access
}

// Credential is a secret the sandbox uses without seeing its value. The
// backend injects the value on requests to Endpoints only.
type Credential struct {
	// Key identifies the credential to the caller; Prepared.Placeholders
	// uses the same key.
	Key        string
	Value      string
	AuthStyle  AuthStyle
	HeaderName string
	Endpoints  []Endpoint
}

// PrepareRequest is everything a sandbox needs before it starts.
type PrepareRequest struct {
	// Workspace is the backend's isolation boundary the sandbox runs in.
	Workspace   string
	Credentials []Credential
	// Hosts are endpoints the sandbox may reach with no credential.
	Hosts []Endpoint
}

// Prepared is the result of Prepare.
type Prepared struct {
	Handle *Handle
	// Placeholders maps each Credential.Key to the opaque string the
	// sandbox sends in place of the credential's value. It may be an EnvRef,
	// which the executor replaces with that variable from its environment.
	Placeholders map[string]string
}

// EnvRef returns the reference to environment variable name that a placeholder
// may be: ${name}.
func EnvRef(name string) string { return "${" + name + "}" }

// RunRequest is the HTTP request forwarded to the executor in the sandbox.
type RunRequest struct {
	Path        string
	ContentType string
	Body        []byte
	// OnReady, if set, is called once the sandbox is ready, before the
	// executor starts.
	OnReady func()
}

// RunResponse is the executor's HTTP response.
type RunResponse struct {
	StatusCode  int
	ContentType string
	Body        []byte
}

// Handle names the objects one sandbox owns. Cleanup deletes all of them.
type Handle struct {
	Workspace string
	// Sandbox is the sandbox name, or empty for an orphan with no sandbox.
	Sandbox   string
	Providers []string
	Profiles  []string
	// Hosts are the credential-free endpoints Run puts in the sandbox policy.
	Hosts []Endpoint
}

func (h *Handle) String() string {
	return fmt.Sprintf("workspace=%s sandbox=%s providers=%v profiles=%v",
		h.Workspace, h.Sandbox, h.Providers, h.Profiles)
}

// Backend creates, runs, and deletes sandboxes.
type Backend interface {
	// Prepare stores the credentials outside the sandbox and returns a
	// handle and a placeholder for each credential. On error, the caller
	// still calls Cleanup on a non-nil handle.
	Prepare(ctx context.Context, req PrepareRequest) (*Prepared, error)
	// Run creates the sandbox, starts the executor, and forwards req to it
	// once. It never re-sends req.
	Run(ctx context.Context, h *Handle, req RunRequest) (*RunResponse, error)
	// Cleanup deletes everything h owns. Objects already gone are not errors.
	Cleanup(ctx context.Context, h *Handle) error
	// ListOrphans returns handles in workspace that the reaper may pass to
	// Cleanup: sandboxes older than the exec timeout, and providers and
	// profiles whose sandbox is gone once they pass a minimum age.
	ListOrphans(ctx context.Context, workspace string) ([]*Handle, error)
}
