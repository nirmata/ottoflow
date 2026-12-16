# Proposal: OpenShell as the Agent Sandbox Backend

**Status**: Draft  
**Supersedes**: the direct Agent Substrate design in https://github.com/nirmata/ottoflow/pull/271, which remains the fallback (see [Alternatives considered](#alternatives-considered))  
**Issue**: https://github.com/nirmata/ottoflow/issues/272

## Problem

Every `agentRef` step in a cluster runs in one shared, long-lived process: the agent-executor Deployment. The runner Job POSTs the prompt and context to `/api/exec/{agentNamespace}/{agentName}` (`internal/workflow/executor/exec_client.go`), and the agent-executor runs the LLM tool loop and the agent's MCP clients in-process, including stdio MCP subprocesses (`internal/agent/default_executor.go`, `internal/agent/mcp_client_impl.go`).

As a result:

- **Shared credentials.** LLM API keys, MCP credentials, the agent-executor's ServiceAccount token, and its TLS key sit next to every tenant's untrusted tool execution (surface B in [PROPOSAL_AGENT_SANDBOXING.md](PROPOSAL_AGENT_SANDBOXING.md)).
- **No per-execution isolation.** A hostile or buggy MCP tool in one run shares a kernel, a filesystem, and a network identity with every other run on the same replica.

[PROPOSAL_AGENT_SANDBOXING.md](PROPOSAL_AGENT_SANDBOXING.md) Layer 2 recommends per-execution sandboxes through `kubernetes-sigs/agent-sandbox`, and `docs/dev/DESIGN.md` reserves `executionMode: sandbox` for it. This proposal fills that reserved mode with OpenShell.

## Background: OpenShell

[OpenShell](https://github.com/NVIDIA/OpenShell) (Apache-2.0) runs agents in sandboxes that a gateway manages. The facts below reflect v0.1.8, the version the spike ran, and the v0.1.10 Helm chart; the project releases about weekly at v0.1.x (v0.1.10 shipped on 2026-11-24), so T3 rechecks them against the release it picks.

- **Gateway and drivers.** A stateful gateway exposes a gRPC API (`CreateSandbox`, `DeleteSandbox`, `ExecSandbox`, `ForwardTcp`, providers, and policy). Compute drivers run the sandboxes: Docker, Podman, Kubernetes, and MicroVM today. The Kubernetes driver creates `agent-sandbox` `Sandbox` resources and needs a CNI that enforces NetworkPolicy.
- **Supervisor.** Each sandbox runs a supervisor that enforces policy: an egress proxy with L7 REST inspection, a per-path binary allowlist, and Landlock and seccomp.
- **Providers and profiles.** A *profile* names a credential, its auth style (for example `bearer`), its endpoints with an access preset (`read-only`, `read-write`, or `full`), and the binaries that may use it. A *provider* holds the credential value. The sandbox sees only a placeholder such as `openshell:resolve:env:MCP_TOKEN`, and the proxy swaps in the real value for requests to the bound endpoints only. The gateway can also mint OAuth2 client-credentials tokens itself (`--strategy oauth2-client-credentials`).
- **Go SDK.** `github.com/ai-openshell/sdk-go`, versioned with OpenShell releases. It requires Go 1.26, which OttoFlow already uses.
- **Workspaces and roles.** A workspace is an access and resource boundary: sandboxes, providers, profiles, and policies belong to one workspace. A Workspace Admin manages providers, profiles, and policies in that workspace, and a Workspace User creates sandboxes and uses its providers. With mTLS, the gateway maps a client certificate's subject to a user principal.
- **Credential storage.** By default the gateway encrypts provider credentials in its database with AES-256-GCM under a key-encryption key held in a Kubernetes Secret. Vault and Kubernetes Secret credential drivers are alternatives.
- **Gateway deployment.** The chart defaults to one gateway replica on SQLite. More replicas need an external PostgreSQL database (`server.externalDbSecret`). Anonymous telemetry is on by default (`telemetryEnabled: true`).
- **Substrate.** A Substrate compute driver is an open community proposal (https://github.com/NVIDIA/OpenShell/issues/3362), not a maintainer commitment, and it needs upstream contract changes first. One contributor reports the microVM class working on Substrate 1.0. On gVisor, the sandbox supervisor fails closed, because gVisor lacks Landlock and a seccomp flag it needs (https://github.com/NVIDIA/OpenShell/issues/3362#issuecomment-6339445904), so gVisor doesn't qualify today. The API has `SuspendSandbox` and `ResumeSandbox`, but no bundled driver implements them yet.

## Why OpenShell

This proposal keeps the agent-executor gateway, standalone executor, and exec contract from the direct Agent Substrate design (see [Alternatives considered](#alternatives-considered)), and changes the backend the gateway calls.

- **Most credentials leave the sandbox from the first release.** In the direct Substrate design, the first release sends LLM keys and MCP credentials into the actor, and a later phase moves only Secret-held static headers to egress injection. Per-run tokens and OAuth2 client credentials still reach the actor (https://github.com/nirmata/ottoflow/issues/273). OpenShell injects credentials at its proxy today, and its gateway-side OAuth2 minting and per-sandbox providers may close most of https://github.com/nirmata/ottoflow/issues/273.
- **One integration, several backends.** OpenShell's drivers cover plain Kubernetes with `agent-sandbox` (the Layer 2 plan) and microVMs today. If https://github.com/NVIDIA/OpenShell/issues/3362 lands, they also cover Substrate, and the operator picks the driver in OpenShell's configuration, with no second OttoFlow integration. That's an option, not a plan: OttoFlow revisits it at the Phase 0 exit review and again by 2027-03-31 (see [Exit criteria and fallback](#exit-criteria-and-fallback)).
- **Less OttoFlow code.** OpenShell provides the egress allowlist, L7 method checks, binary allowlist, and credential resolution that the direct Substrate design builds from `CreateActorEgressPolicy` and `replaceHeaders` rules.
- **The spike passed.** A Go client drove OpenShell end to end on kind (see [Spike results](#spike-results)).

What OttoFlow gives up, for now:

- **Warm start and density.** Sandbox creation takes about 5 seconds on the Kubernetes driver. Substrate's documentation claims resume in under 500 ms from a warm pool; OttoFlow hasn't measured it. Suspend isn't available until a driver implements it.
- **API maturity.** OpenShell is at v0.1.x with weekly releases; Substrate declares a 1.0 API.

## Alternatives considered

### Direct Agent Substrate integration (fallback)

[Agent Substrate](https://github.com/agent-substrate/substrate) (Apache-2.0, 1.0 API) schedules stateful *actors* onto a warm pool of gVisor or microVM *worker* pods, and snapshots an actor to suspend it and restore it on any free worker. Actors are created through the `ateapi` gRPC API, not as CRDs, and belong to an *atespace*. Callers reach an actor only through `atenet-router` with an `ate-target-actor` header over SPIFFE mTLS. Actors are default-deny, and their egress goes through `atenet-egress`, which can inject credentials into outbound requests.

The design, first proposed in https://github.com/nirmata/ottoflow/pull/271 (closed in favor of this proposal; full text at [e03c799](https://github.com/nirmata/ottoflow/blob/e03c799/docs/dev/PROPOSAL_AGENT_SUBSTRATE.md)):

- **API.** `executionMode: substrate` on the Agent. The operator maps each namespace to one atespace, and every actor runs the operator's executor template, never one the Agent names.
- **Dispatch.** The agent-executor gateway authorizes the caller as today, creates an actor named with an `ottoflow-` prefix, writes the actor's egress policy with `CreateActorEgressPolicy` (the LLM host, remote MCP and OAuth2 token hosts, and the namespace's extra hosts), forwards the resolved request through the router, and deletes the actor afterward. It never re-sends a request once it reaches the router, and a reaper deletes orphaned actors.
- **Credentials.** In the first release, the gateway sends LLM keys and MCP credentials in the resolved request, so they reach the actor for one step. A later phase moves Secret-held LLM keys and static MCP headers into `replaceHeaders` egress rules, with placeholders in the actor and the egress trust bundle mounted for HTTPS. Per-run tokens, OAuth2 client credentials, and stdio Secret env values still reach the actor.
- **Run-scoped actors.** A final phase reuses one actor across a run and suspends it while the run waits, which is Substrate's main density gain.

**Pros**: Warm start, suspend and resume, and a 1.0 API.  
**Cons**: More OttoFlow code for egress policy and credential injection, credentials inside the sandbox until a later phase, and a second integration if OttoFlow also needs a backend other than Substrate.  
**Decision**: Not the first path. It stays the fallback (see [Exit criteria and fallback](#exit-criteria-and-fallback)). Switching keeps the gateway, the API, and the standalone executor, but not the credential model: OpenShell puts placeholders in the resolved request and mints OAuth2 tokens in its gateway, while Substrate uses `replaceHeaders` rules and a mounted trust bundle. To keep a switch contained, the gateway calls the backend through a backend-neutral interface (see [Backend interface](#backend-interface)).

### Runner calls the sandbox backend directly

The runner creates the sandbox and sends the exec request itself, with no gateway hop.

**Pros**: No extra hop.  
**Cons**: Every runner identity, in every namespace that runs WorkflowRuns, needs backend credentials, and they sit in the runner pod, which already runs untrusted direct `MCPToolCall` steps.  
**Decision**: Rejected.

### Delegate to kagent `SandboxAgent`s

Either call a kagent `SandboxAgent` from an `externalAgentRef` step, or have the controller render each Agent as a `SandboxAgent` (`executionMode: kagent`).

**Pros**: kagent manages the sandbox lifecycle.  
**Cons**: kagent documents no A2A endpoint for `SandboxAgent`s, and `externalAgentRef` can't set the headers Substrate's router needs. The agent would be defined in kagent, so `mcpTools`, `outputExtraction`, token usage, and the agent-executor's authorization checks don't apply, and kagent becomes a requirement for every install.  
**Decision**: Rejected.

## Spike results

The spike ran OpenShell v0.1.8 with the Kubernetes driver on a kind cluster, driven by a Go program that uses `sdk-go` v0.1.8 over mTLS.

**A Go service can drive sandboxes.** Create, wait for ready, exec, and delete work through the SDK. An HTTP server inside the sandbox answered requests through `ForwardTcp`, which is the request and response pattern the gateway needs. The first request on a forwarded connection took 7–11 ms, and later ones 5–7 ms. Each exec took about 15 ms.

**Credentials stay outside the sandbox.**

- The sandbox environment held only placeholders. The proxy injected the real bearer token over HTTP to an in-cluster server and over HTTPS to `httpbin.org`.
- The sandbox received `SSL_CERT_FILE` and similar variables for the proxy's CA, and no proxy variables, so interception is transparent to clients that read them. Node.js ignores `SSL_CERT_FILE` and needs `NODE_EXTRA_CA_CERTS`, so `npx` servers over HTTPS are untested.
- The proxy rejected a credential sent to a host its profile doesn't bind, and blocked a host that no policy allows.
- A raw socket to an allowed host's name was allowed, and to its IP address was refused (`EPERM`).
- The `read-only` preset blocked POST, so MCP endpoints need `read-write` or `full`.

**Latency.** Seven create and delete cycles, with the image already on the node:

| Measure | Result |
|---|---|
| Create to ready | 5.1–8.8 s; 5.1–5.7 s after the first runs |
| Delete | 2.5–3.6 s |

**Gaps.**

- The Kubernetes driver returns `compute driver does not support sandbox suspend`.
- The typed SDK can't set an endpoint's access preset or enforcement mode on a profile, so profile import used the raw gRPC types that `sdk-go` also exports.
- Sandbox names are limited to 19 characters.
- One supervisor pod went to `Error` during deletion before the driver removed it.

**Not tested.** Gateway-side OAuth2 minting, per-sandbox providers created and deleted per call, the Go agent-executor binary under the binary allowlist, `uvx` and `npx` stdio servers (including Node.js over HTTPS), whether the proxy CA is per sandbox or shared, sandbox-policy hosts that carry no credential, sandbox-to-sandbox traffic, concurrent sandboxes, cold image pulls, footprint per sandbox, and the Substrate driver.

## Proposed design

### API

Use the `executionMode` value that `docs/dev/DESIGN.md` FR1B.7 already reserves:

```yaml
apiVersion: ottoflow.nirmata.io/v1alpha1
kind: Agent
spec:
  modelProvider: anthropic
  executionMode: sandbox        # service (default) | sandbox
```

- `executionMode` defaults to `service`, so existing Agents keep today's behavior.
- The Agent names no image, driver, or OpenShell workspace. Every sandbox runs the operator's executor image, so an Agent author can't swap the image and skip the checks the executor runs.
- Each Kubernetes namespace maps to at most one OpenShell workspace, so each tenant namespace gets its own workspace. The gateway's configuration (a chart value) sets the mapping in one of two modes: an explicit list of namespace-to-workspace entries, or a same-name rule that maps a namespace to the workspace of the same name, for installs that create tenant namespaces on the fly. Explicit entries take precedence. OpenShell workspace names are DNS labels of at most 19 characters with no `--`, while namespace names can have up to 63 characters, so the same-name rule maps only namespaces whose names are valid workspace names. Any other namespace needs an explicit entry, or its `sandbox` steps fail at dispatch step 2. Under the same-name rule, whoever creates the namespace also creates its workspace and makes the agent-executor's OpenShell principal a Workspace Admin in it (see [Gateway identity and authorization](#gateway-identity-and-authorization)); the gateway doesn't create workspaces. The gateway runs an Agent's sandboxes only in the workspace mapped to the Agent's namespace.
- A validating webhook rejects `sandbox` when the feature is off.
- **Fail closed.** A `sandbox` step never falls back to `service` mode. If the namespace has no workspace, the OpenShell gateway is unreachable, or any setup call fails, the step fails with an error that names the stage.

**Which Agents fit.** `sandbox` mode suits Agents whose tools are remote MCP servers or stdio servers that need no cluster access. Agents whose MCP tools need cluster credentials, such as a kubectl MCP server, stay in `service` mode until a scoped cluster identity for sandboxes exists (see [Future work](#future-work)). The first release supports the `openai`, `anthropic`, `google`, `gemini`, and `nirmata` model providers at their default endpoints, with no `spec.config.endpoint`.

### Sandbox image: the agent-executor in standalone mode

As in the direct Substrate design, the sandbox runs the agent-executor binary with a standalone flag. In that mode it has no Kubernetes client, no ServiceAccount token, and no TLS key, listens on plain HTTP on `127.0.0.1`, and accepts a resolved request: today's `ExecRequest` plus the Agent spec and a resolved MCP client configuration for each MCPServer. It runs the same `RoutingAgentExecutor` as `service` mode and returns today's `ExecResponse`. Credentials in the resolved request are opaque placeholder strings that the backend supplies; the resolved request carries no OpenShell types.

### Backend interface

The gateway calls the sandbox backend through an interface in `internal/agent/`, so the exec handler holds no OpenShell types:

- `Prepare` takes the resolved credentials and hosts, and returns a handle and the placeholder string for each credential.
- `Run` creates the sandbox, forwards the resolved request, and returns the response.
- `Cleanup` deletes everything the handle owns.
- `ListOrphans` returns objects the reaper may delete.

The OpenShell implementation maps these to profiles, providers, and sandboxes. A direct Substrate implementation would map them to an actor, its egress policy, and `replaceHeaders` rules.

### Gateway dispatch

For a `sandbox` Agent, the agent-executor's exec handler:

1. Authenticates the caller and checks its `invoke` grant, as today. That check is one grant in the release namespace, and the Agent's namespace comes from the request URL, so it doesn't stop a run in one tenant namespace from naming an Agent in another. The gateway therefore also checks, with a SubjectAccessReview, that the caller's ServiceAccount may `use` Agents in the Agent's namespace, and refuses the call otherwise. An operator can still share an Agent across namespaces by granting that verb. The gateway then reads the Agent and its MCPServers. The run headers (see **Observability** below) are for logs only and never feed this check.
2. Looks up the workspace mapped to the Agent's namespace, and fails the call if there is none.
3. Takes a slot under the namespace's concurrency cap (see **Concurrency** below), waiting if none is free.
4. Builds the sandbox's profiles and providers:
   - A profile per credentialed endpoint: the LLM provider endpoint and each remote MCPServer with static header auth (`bearer`, `apiKey`, or `basic`), with the auth style, the `read-write` access preset (LLM and MCP calls are POST requests), and the executor binary. Request-body credential rewrite stays off, which is OpenShell's default. With it on, a tool could put the placeholder in a prompt, the proxy would send the real key to the LLM, and the model could echo it back into the sandbox.
   - A provider per profile, holding the value the gateway resolves from the Secret, or from the `X-LLM-Env` header for per-run tokens such as `NIRMATA_LLM_TOKEN`.
   - For an OAuth2 MCPServer, a provider that the OpenShell gateway refreshes with the client-credentials strategy, so the client secret never reaches the sandbox.

   The gateway names these after the sandbox, so they live and die with it.
5. Calls `CreateSandbox` in the workspace with the operator's executor image, the providers above, and a sandbox policy for the hosts with no credential:
   - Remote MCPServers with no `spec.auth` or `none` auth, at `read-write`.
   - Package registries that `uvx` and `npx` stdio servers reach, at `read-only`, so a sandbox can download packages but can't publish them.
   - The extra hosts the operator configures for the namespace, at the preset the operator sets, `read-only` by default.

   It waits for the sandbox to be ready. Sandbox names use a fixed `of-` prefix and fit OpenShell's 19-character limit.
6. Starts the standalone executor with `ExecSandbox`, and POSTs the resolved request to it through `ForwardTcp`.
7. Deletes the sandbox and its providers and profiles when the call finishes, fails, or is cancelled.
8. Returns the executor's `ExecResponse` to the runner unchanged.

**Timeouts and retries.** The gateway is bounded by the runner's request context, which times out after 30 minutes (`internal/workflow/executor/exec_client.go`). The gateway may retry the setup calls in steps 4 and 5, but once it has sent the request to the sandbox it never re-sends it or creates a second sandbox for the same call, since the exec endpoint isn't idempotent.

**Orphaned sandboxes.** If the gateway restarts during a step, its cleanup never runs. On startup and then every 5 minutes, the gateway lists objects with the step-scoped `of-` prefix in its mapped workspaces:

- It deletes sandboxes older than the runner's 30-minute exec timeout.
- It deletes providers and profiles whose sandbox no longer exists, once they're 5 minutes old (so a dispatch still in setup keeps them). This includes ones left by a setup that failed before `CreateSandbox`. Orphaned providers hold real credentials, so this bounds how long they survive: about 10 minutes after their sandbox goes, instead of 30.

Run-scoped sandboxes (Phase 2) use a different prefix, so this age rule never deletes them.

**Concurrency.** The gateway caps concurrent sandboxes per namespace (a chart value). A call takes its slot in step 3, before it creates any provider or profile, so a call that waits for a slot holds nothing the reaper could delete. A call over the cap waits until its request context ends, then fails.

**Version check.** Each OttoFlow release states a supported range of OpenShell releases: a minimum, and an upper bound that excludes the next minor version. On startup and then every 5 minutes, the gateway reads the OpenShell gateway's version from its health RPC. If the version is outside the range, sandbox mode is off until a later check finds a supported version, and the gateway logs why, so `sandbox` steps fail closed. An OpenShell upgrade within the range keeps sandbox mode on, and an upgrade back into the range turns it on again without a restart.

**Observability.** The gateway reports each failure as an `ExecErrorResponse` whose message names the stage and the sandbox. The runner adds headers with the WorkflowRun namespace and name and the step name, and the gateway logs them with the sandbox name. The gateway exports metrics for sandbox create-to-ready latency, failures by stage, active sandboxes by namespace, calls waiting on the concurrency cap, and orphans reaped.

### Credentials

| Credential | Where it lives |
|---|---|
| LLM keys from Secrets | OpenShell provider; placeholder in the sandbox |
| Per-run tokens (`X-LLM-Env`) | Per-sandbox provider; placeholder in the sandbox |
| Remote MCP `bearer`, `apiKey`, `basic` | OpenShell provider; placeholder in the sandbox |
| Remote MCP `oauth2` | Planned: OpenShell gateway mints the token. Until the backend supports it, a `sandbox` step with an OAuth2 MCPServer fails at dispatch |
| stdio MCP Secret env values | Sent in the resolved request; in the sandbox for one step |
| Kubernetes credentials | None; MCP tools that need cluster access don't fit `sandbox` mode yet |

Providers copy the resolved values into OpenShell's credential store, which encrypts them at rest by default (see [Background](#background-openshell)). Installs that need a different store can enable OpenShell's Vault credential driver.

The per-run and OAuth2 rows depend on the follow-up spike (Phase 0). If either fails, that credential reaches the sandbox for one step, as in the direct Substrate design, and https://github.com/nirmata/ottoflow/issues/273 stays open for it.

### Network and policy

- The gateway's egress allowlist gains the OpenShell gateway's gRPC endpoint.
- Sandbox egress is enforced by OpenShell's proxy and the NetworkPolicy the Kubernetes driver manages. A sandbox reaches only its Agent's LLM endpoint, its MCP servers, the package registries (read-only), and the configured extra hosts. T2 confirms that one sandbox can't reach another.
- Agents, MCPServers, and Workflows are still CRDs, so admission policies on them apply as in `service` mode. The `mcpTools` allowlist and the executor's other checks run inside the sandbox unchanged.

### Gateway identity and authorization

The agent-executor authenticates to OpenShell with a client certificate that maps to one OpenShell principal. That principal is a Workspace Admin in each mapped workspace, since it creates providers and profiles there, and isn't a Platform Admin. With OIDC roles configured (see below), OpenShell enforces workspace membership, so the principal can't act in a workspace it isn't a member of. OpenShell's docs describe no per-member limit on which image or provider a member uses within a workspace (T4 confirms this), so the gateway's own checks (the operator's image, the namespace mapping) are what keep an Agent to its workspace. The certificate is therefore a high-value credential, held only by the agent-executor.

OpenShell enforces workspace membership only when the gateway has OIDC role configuration (`admin_role` and `user_role`). A gateway with mTLS alone treats every authenticated caller as a Platform Admin (verified on v0.1.10), so the agent-executor's certificate can act in every workspace, and only OttoFlow's own namespace mapping keeps an Agent to its workspace. Configure OIDC roles on the OpenShell gateway for it to enforce the workspace boundary; with mTLS client certificates, also enable `mtls_auth` so the certificate carries the role. T4 records the Kubernetes RBAC the OpenShell gateway's ServiceAccount needs in workspace namespaces.

### Substrate later

If the Substrate driver lands, the operator configures it in OpenShell, and OttoFlow doesn't change, because the gateway calls the same OpenShell API. Suspend becomes possible when a driver implements `SuspendSandbox`. Until then, Substrate is an option, not a dependency of this plan.

### Exit criteria and fallback

Phase 0 ends with a review against these criteria. OttoFlow proceeds to Phase 1 only if all of them hold:

- T1 confirms that per-sandbox providers work and that deleting a sandbox leaves no credential behind.
- T2 confirms that the executor and common `uvx` and `npx` servers run under the generated policy, including Node.js over HTTPS.
- T3 measures create to ready under 10 seconds at the 95th percentile with 10 concurrent sandboxes and a cached image.
- Moving from v0.1.8 to the release T3 picks needs no changes beyond the client package.

OttoFlow returns to the direct Substrate design if any criterion fails, if two consecutive OpenShell upgrades each break the client package, or if https://github.com/NVIDIA/OpenShell/issues/3362 has no maintainer-accepted design by 2027-03-31 and suspend is needed by then.

## Phases

0. **Follow-up spike.** Test gateway-side OAuth2 minting, per-sandbox providers, the Go executor and `uvx` and `npx` stdio servers under the binary allowlist, sandbox-policy hosts, sandbox-to-sandbox isolation, concurrent sandboxes, and cold image pulls. Measure the footprint per sandbox (pods, CPU, and memory, including supervisors) and the OpenShell gateway's footprint. Pick the OpenShell release to target. Ends with the exit review above.
1. **Step-scoped sandboxes.** The API field, webhook, standalone executor, gateway dispatch with credentials in providers, reaper, and chart values. Each step pays about 5 seconds of startup.
2. **Run-scoped sandboxes.** A `sandboxScope: run` field reuses one sandbox across a run's agent steps, carries the WorkflowRun UID in the exec request, and deletes the sandbox when the run ends. Run-scoped sandboxes use their own prefix, which the step-scoped age rule skips; the reaper deletes them only once their WorkflowRun has finished or no longer exists.
3. **Substrate and suspend.** Validate the Substrate driver once it exists, and suspend run-scoped sandboxes while a run waits, if the driver supports it.

## Files to change

| File | Change |
|---|---|
| `api/v1alpha1/agent_types.go` | Add `executionMode`; run `make manifests generate codegen-docs` |
| `internal/webhook/agent_mcpserver_validators.go` | Reject `sandbox` when the feature is off |
| `cmd/agent-executor/main.go` | Standalone mode flag; OpenShell gateway configuration |
| `internal/workflow/executor/exec_handler.go` | Branch on `executionMode`; map the namespace to a workspace; build profiles and providers; create, forward to, and delete the sandbox; reap orphans |
| `internal/workflow/executor/exec_client.go` | Send the WorkflowRun and step headers |
| `internal/agent/` | Backend interface; OpenShell implementation over `sdk-go` |
| `charts/ottoflow/` | OpenShell endpoint and client certificate, the namespace-to-workspace mapping (explicit or same-name), extra hosts per namespace, the per-namespace concurrency cap, and the executor image digest; all off by default |
| `docs/dev/DESIGN.md` | Mark `sandbox` and the `executionMode` field as implemented, with OpenShell as the backend |
| `samples/workflows/` | One `sandbox` Agent sample |

## Testing and verification

- Unit tests: webhook validation; gateway dispatch with a fake OpenShell client, including cleanup on success, failure, and cancellation, no re-send after the request reaches the sandbox, refusal of a caller that may not use Agents in the Agent's namespace, refusal of an unmapped namespace, the concurrency slot taken before setup, the version range and its recheck, the profiles and providers built from the Agent and its MCPServers, and the reaper; the standalone executor with resolved specs and no Kubernetes client.
- e2e on kind with OpenShell's Kubernetes driver: an `agentRef` step on a `sandbox` Agent returns the same outputs and token usage as in `service` mode, only placeholders appear in the sandbox, and no sandbox or provider remains after the run.
- Measure step latency against `service` mode, including `uvx` and `npx` stdio servers.

## Rollout and backward compatibility

- `executionMode` defaults to `service`; Agents without it behave as today.
- `sandbox` mode requires an installed OpenShell gateway and, for the Kubernetes driver, the `agent-sandbox` controller and a CNI that enforces NetworkPolicy. The chart doesn't install them. The install docs say to:
  - Run the OpenShell gateway with at least 2 replicas and an external PostgreSQL database for production, because every `sandbox` step depends on it and the default is one replica on SQLite.
  - Set `telemetryEnabled: false` unless you want OpenShell to send anonymous telemetry.
  - Keep the key-encryption key Secret, or use the Vault credential driver.
- The feature is off in the chart by default; with it off, the webhook rejects `executionMode: sandbox`.
- Each OttoFlow release builds against one `sdk-go` version and supports a range of OpenShell releases (see [Version check](#gateway-dispatch)). CI runs the e2e test against the newest OpenShell release in the range, and raising the minimum is an explicit change with its own e2e run, because the API changes between v0.1.x releases.

## Open questions

1. **Long-lived or per-sandbox providers.** This proposal creates providers per sandbox, which keeps Secret changes simple but adds API calls to every dispatch. Should a controller instead reconcile long-lived providers for Secret-held credentials?
2. **Typed SDK gaps.** Should OttoFlow contribute access presets and enforcement mode to `sdk-go`'s typed profile import, or use the raw gRPC types?
3. **Default driver.** Should the docs recommend the Kubernetes driver or the MicroVM driver for production? gVisor doesn't qualify for either today (see [Background](#background-openshell)).
4. **Workspace creation.** Under the same-name mapping, should OttoFlow document a recipe (for example, a Kyverno generate policy) that creates a workspace, and makes the agent-executor's principal a Workspace Admin in it, when a tenant namespace is created?

## Future work

- Run direct `MCPToolCall` stdio servers in sandboxes, closing the runner-side surface in [PROPOSAL_AGENT_SANDBOXING.md](PROPOSAL_AGENT_SANDBOXING.md).
- Expose run-scoped sandboxes to `serve-a2a`, so long A2A tasks survive waits.
- Give sandboxes a scoped, short-lived cluster identity, so Agents whose MCP tools need cluster access can use `sandbox` mode.
