# OttoFlow Helm Chart

This Helm chart installs [OttoFlow](https://github.com/nirmata/ottoflow) - Agentic Workflow Orchestrator for Kubernetes.

## Prerequisites

- Kubernetes 1.29+
- Helm 3.0+
- kubectl configured to access your cluster

## Installation

### Quick Start

From OCI registry (recommended):
```bash
helm install ottoflow oci://ghcr.io/nirmata/ottoflow --version <version> --namespace ottoflow --create-namespace
```

### Install from Local Chart

```bash
# Clone the repository
git clone https://github.com/nirmata/ottoflow.git
cd ottoflow

# Ensure CRDs are synced to chart (if building from source)
make sync-crds

# Install using local chart
helm install ottoflow ./charts/ottoflow --namespace ottoflow --create-namespace
```

### Install with Custom Values

```bash
# Create a values file
cat > my-values.yaml <<EOF
controller:
  image:
    repository: my-registry/controller
    tag: v1.0.0
  replicaCount: 2
  resources:
    limits:
      cpu: 1000m
      memory: 256Mi
    requests:
      cpu: 100m
      memory: 128Mi
EOF

# Install with custom values
helm install ottoflow ./charts/ottoflow -f my-values.yaml --namespace ottoflow --create-namespace
```

## Configuration

The following table lists the configurable parameters and their default values:

### Global Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `global.imageRegistry` | Global Docker image registry | `ghcr.io/nirmata/ottoflow` |
| `global.imagePullPolicy` | Global image pull policy | `IfNotPresent` |
| `global.imagePullSecrets` | Global image pull secrets | `[]` |

### Controller Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `controller.image.registry` | Controller image registry | `ghcr.io/nirmata/ottoflow` |
| `controller.image.repository` | Controller image repository | `controller` |
| `controller.image.tag` | Controller image tag | `""` (defaults to `v<appVersion>`) |
| `controller.image.fullOverride` | Override full image name | `""` |
| `controller.replicaCount` | Number of controller replicas | `1` |
| `controller.nameOverride` | Override controller name | `""` |
| `controller.fullnameOverride` | Override full name | `""` |
| `controller.serviceAccount.create` | Create service account | `true` |
| `controller.serviceAccount.name` | Service account name | `""` |
| `controller.serviceAccount.annotations` | Service account annotations | `{}` |
| `controller.podSecurityContext` | Pod security context | See values.yaml |
| `controller.securityContext` | Container security context | See values.yaml |
| `controller.resources` | Controller resources | See values.yaml |
| `controller.nodeSelector` | Node selector | `{}` |
| `controller.tolerations` | Tolerations | `[]` |
| `controller.affinity` | Affinity rules | `{}` |
| `controller.podAnnotations` | Pod annotations | `{}` |
| `controller.podLabels` | Pod labels | `{}` |
| `controller.env` | Extra environment variables | `[]` |
| `controller.args` | Command arguments (flags); chart injects runner image, RBAC roles, and agent-executor flags automatically | `["--leader-elect"]` |
| `controller.callback.addr` | Listen address for the callback server (`--callback-addr`); always on. Requires a controller image from the same release as the chart (default `controller.image.tag` empty = appVersion); an older `controller.image.tag` exits at start with `flag provided but not defined: -callback-addr` | `:8084` |
| `controller.mcp.enabled` | Serve the cluster's Workflows as MCP tools (`--mcp-addr`) | `false` |
| `controller.mcp.addr` | Listen address for the MCP server; the endpoint is `/mcp` | `:8090` |
| `controller.mcp.service.enabled` | Create a Service for the MCP port | `true` |
| `controller.mcp.service.type` | MCP Service type | `ClusterIP` |
| `controller.mcp.service.port` | MCP Service port | `8084` |
| `controller.livenessProbe` | Liveness probe config | See values.yaml |
| `controller.readinessProbe` | Readiness probe config | See values.yaml |
| `controller.terminationGracePeriodSeconds` | Termination grace period | `10` |
| `controller.metrics.enabled` | Enable metrics: `--metrics-bind-address`, a `metrics` container port, and a metrics Service | `true` |
| `controller.metrics.port` | Port the controller serves `/metrics` on | `8080` |
| `controller.metrics.serviceMonitor.enabled` | Enable ServiceMonitor | `false` |
| `controller.prometheusURL` | Prometheus URL for CEL `prometheusMetrics()`; passed to workflow runner Jobs | `""` |
| `controller.eventTriggerAllowedSourceNamespaces` | Workflow namespaces whose event triggers may watch other or all namespaces (Workflows there get the controller's watch access in every namespace); passed as `--event-trigger-allowed-source-namespaces` | `[]` |

Controller configuration is passed via **command-line flags** (args). The chart injects `--workflow-runner-image`, `--workflow-runner-service-account`, `--workflow-runner-cluster-role`, and when agent-executor is enabled, `--agent-executor-caller-cluster-role`, `--runner-agent-user-cluster-role` (with `rbac.create`), `--agent-executor-service-name` and `--agent-executor-namespace`. Pass additional flags via `controller.args` (e.g. `--secret-source-namespace`). **Prometheus URL:** set `controller.prometheusURL`; the controller uses it and passes it to every workflow runner Job, so it is environment-specific and does not need to be in the workflow. See [Configuration Reference](../../docs/user/reference/configuration.md) for all controller flags.

**Runner Job secrets**: If the runner Job references Secret-backed volumes that exist in another namespace, the controller copies those secrets into the WorkflowRun's namespace before creating the Job. By default the source namespace is the Workflow's namespace. To copy from a fixed namespace instead, pass `--secret-source-namespace=<namespace>` in `controller.args`. Secrets of type `kubernetes.io/tls` in the namespaces set by `--namespace` and `--agent-executor-namespace` (both the install namespace by default) are never copied; the run fails, so create that Secret in the run's namespace instead.

### Workflow Runner Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `workflowRunner.serviceAccountName` | ServiceAccount for runner Jobs. When empty, the controller derives a per-workflow `{workflow-name}-runner` ServiceAccount bound to the narrowed `ottoflow-runner-role`. An existing derived or shared account must carry `app.kubernetes.io/part-of: ottoflow` (see [Runner ServiceAccount label](#runner-serviceaccount-label)); use a dedicated name, never `default` | `""` |
| `workflowRunner.clusterRole` | ClusterRole bound to runner ServiceAccounts | `""` (defaults to `<fullname>-runner-role`) |
| `workflowRunner.imagePullSecrets` | Image pull secrets for the runner Job pod | `[]` (falls back to `global.imagePullSecrets`) |
| `workflowRunner.image.registry` | Runner image registry | `ghcr.io/nirmata/ottoflow` |
| `workflowRunner.image.repository` | Runner image repository | `workflow-runner` |
| `workflowRunner.image.tag` | Runner image tag | `""` (defaults to `v<appVersion>`) |
| `workflowRunner.image.fullOverride` | Override the full runner image name | `""` |
| `workflowRunner.podLabelsPartOf` | Override the `app.kubernetes.io/part-of` label on runner pods (e.g. for a policy exemption) | `""` (controller default) |
| `workflowRunner.runAsUser` / `workflowRunner.runAsGroup` | UID and GID for runner Job pods; `0` omits the field so the platform assigns it (set both to `0` on OpenShift `restricted-v2`) | `65532` |
| `workflowRunner.ttlSecondsAfterFinished` | Seconds after a runner Job completes before it is deleted. Lower it for high-frequency cron to avoid pod buildup | `0` (controller default, 3600) |
| `workflowRunner.llmCredentialsSecret` | Name of a Secret looked up in each WorkflowRun's namespace; only allowlisted `NIRMATA_*` keys are injected. See [Multi-Tenant LLM Credentials](../../docs/dev/DESIGN.md#multi-tenant-llm-credentials). A run can override it with `spec.execution.llmCredentialsSecret` | `""` (no injection) |

Runner Jobs run under a least-privilege `ottoflow-runner-role` ClusterRole, separate from the controller's own `ottoflow-role`, so a workflow step cannot escalate to controller-level privileges (writing ServiceAccounts, ClusterRoleBindings, or ValidatingWebhookConfigurations). See [RBAC Customization](#rbac-customization) below to add resources to the runner role, and [RBAC-GENERATION.md](../../docs/dev/RBAC-GENERATION.md) for the full runner RBAC model.

**Setting `rbac.create=false`**: if you manage RBAC objects outside this chart, you must set `workflowRunner.clusterRole` explicitly to the name of the ClusterRole you create — the chart's default (`<fullname>-runner-role`) won't exist when `rbac.create=false`.

### Agent Executor Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `agentExecutor.enabled` | Enable agent-executor service | `true` |
| `agentExecutor.replicaCount` | Number of agent-executor replicas | `1` |
| `agentExecutor.image.registry` | Agent executor image registry | `ghcr.io/nirmata/ottoflow` |
| `agentExecutor.image.repository` | Agent executor image repository | `agent-executor` |
| `agentExecutor.image.tag` | Agent executor image tag | `""` (defaults to `v<appVersion>`) |
| `agentExecutor.image.fullOverride` | Override full image name | `""` |
| `agentExecutor.serviceAccount.create` | Create service account | `true` |
| `agentExecutor.serviceAccount.name` | Service account name | `""` (auto-generated) |
| `agentExecutor.service.type` | Service type | `ClusterIP` |
| `agentExecutor.service.port` | Service port | `8443` |
| `agentExecutor.callerNamespace` | Namespace for RBAC auth (SubjectAccessReview checks invoke callers.gate.ottoflow.nirmata.io/agent-executor-caller in this namespace). Defaults to release namespace. | `""` (defaults to release namespace) |
| `agentExecutor.tls.internal.enabled` | Use internal cert controller (kyverno/pkg) to provision self-signed TLS | `true` |
| `agentExecutor.tls.secretName` | Use existing TLS Secret instead of internal cert generation | `""` |
| `agentExecutor.llmCredentialsSecret` | Secret injected into the agent-executor pod via `envFrom` (LLM provider keys) for steps using `agentRef`, and also mounted at `/etc/ottoflow/llm-credentials`: a provider's key file (e.g. `ANTHROPIC_API_KEY`) is re-read on every call and wins over the same variable in the environment. See the [upgrade note](../../docs/user/upgrades/agent-executor-key-file.md) | `""` (no injection) |
| `agentExecutor.resources` | Resource limits and requests | `{}` (defaults provided) |
| `agentExecutor.sandbox.enabled` | Run Agents with `executionMode: sandbox` in OpenShell sandboxes. Requires an installed OpenShell gateway, which this chart doesn't install | `false` |
| `agentExecutor.sandbox.openshell.endpoint` | OpenShell gateway gRPC endpoint (`host:port`). Required when sandbox mode is on | `""` |
| `agentExecutor.sandbox.openshell.clientCertSecret` | Existing Secret with the agent-executor's client certificate (`tls.crt`, `tls.key`) and the gateway CA (`ca.crt`), mounted at `/etc/ottoflow/openshell-tls`. Required when sandbox mode is on | `""` |
| `agentExecutor.sandbox.executorImage.repository` | Image every sandbox runs. It needs `/bin/sh` and the agent-executor binary at `/ko-app/agent-executor`, which the release `agent-executor-sandbox` image has | `ghcr.io/nirmata/ottoflow/agent-executor-sandbox` |
| `agentExecutor.sandbox.executorImage.digest` | Digest of the sandbox image (`sha256:<64 hex characters>`), for example from `crane digest ghcr.io/nirmata/ottoflow/agent-executor-sandbox:<chart appVersion>`. Required when sandbox mode is on | `""` |
| `agentExecutor.sandbox.workspaces.namespaces` | Explicit namespace-to-workspace entries (`namespace: workspace`); they take precedence over the same-name rule | `{}` |
| `agentExecutor.sandbox.workspaces.sameName` | Map each namespace to the OpenShell workspace of the same name. Maps only namespaces that are valid workspace names: DNS labels of at most 19 characters with no `--`. Any other namespace needs an explicit entry | `false` |
| `agentExecutor.sandbox.extraEgressHosts` | Extra hosts a namespace's sandboxes may reach, keyed by namespace: a list of `host`, optional `port` (default `443`), and optional `access` (`read-only`, `read-write`, or `full`; default `read-only`) | `{}` |
| `agentExecutor.sandbox.maxConcurrentPerNamespace` | Maximum concurrent sandboxes per namespace; a call over the cap waits for a slot | `10` |

**Note**: The agent-executor serves HTTPS and requires TLS certs. By default, the internal certificate controller (kyverno/pkg) provisions self-signed CA and TLS certs—no cert-manager required.

**Note**: The agent-executor service is enabled by default. To disable it:

```yaml
agentExecutor:
  enabled: false
```

### RBAC Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `rbac.create` | Create RBAC resources | `true` |
| `rbac.leaderElection.create` | Create leader election RBAC | `true` |
| `rbac.coreClusterRole.extraResources` | Additional resources for core ClusterRole | `[]` |
| `rbac.viewClusterRole.extraResources` | Additional resources for view ClusterRole | `[]` |
| `rbac.clusterRole.extraResources` | Additional resources for additional ClusterRole | `[]` |
| `rbac.runnerClusterRole.extraResources` | Additional resources aggregated into the runner-only `ottoflow-runner-role` (never into the controller's own roles) | `[]` |

Runner ServiceAccounts hold ConfigMap `get`/`list`/`watch` cluster-wide but can write ConfigMaps (checkpoints, audit snapshots, `mutate` steps) only in the namespace of their run: the controller binds each runner ServiceAccount to `ottoflow-runner-configmap-writer` with a RoleBinding in that namespace. A `mutate` step that writes a ConfigMap in another namespace is denied unless you add a ConfigMap `update`/`patch` rule to `rbac.runnerClusterRole.extraResources` (see the example in `values.yaml`). With `rbac.create=false` the chart renders no such role and the controller creates no binding. The controller flag `--runner-configmap-writer-cluster-role` is new: an older controller image pinned through `controller.image.tag` exits at flag parse, so upgrade the image with the chart.

The agent-executor checks that the caller may `use` `agents.ottoflow.nirmata.io` in the Agent's namespace. The controller binds each runner ServiceAccount to `ottoflow-agent-user` with a RoleBinding in the run's namespace, so same-namespace Agents keep working. An `agentRef` to another namespace needs a grant there; see [Use an Agent in another namespace](../../docs/user/rbac-secret-access.md#use-an-agent-in-another-namespace). The controller flag `--runner-agent-user-cluster-role` is new, so upgrade the controller image with the chart.

#### Runner ServiceAccount label

The controller binds a runner ServiceAccount (the derived `{workflow-name}-runner` or the shared `workflowRunner.serviceAccountName`) to the runner ClusterRole, the agent-executor caller ClusterRole, the ConfigMap-writer role and the agent user role only when the account carries the label `app.kubernetes.io/part-of: ottoflow`. A missing derived account is created with that label, as before. An existing account without it fails the run with a `RunnerServiceAccountNotManaged` Warning event and gets no binding. Nothing is removed at that point: the sweep removes the account's bindings once no live run uses it. A run paused in a callback wait, or retrying after a runner pod failure, on such an account fails when it resumes or retries, so label every runner account you created yourself before upgrading. On a run whose runner Job already exists, the controller checks the label only when it has to create, replace, or change the subjects of the ConfigMap-writer RoleBinding. If the account is unlabelled at that point, it records the same event, creates no RoleBinding and leaves an existing one's subjects as they are, but does not fail the run. If the RoleBinding already exists for the same role and names only that account, it records nothing, even when the label was removed after the run started. If it exists for a different role (the ConfigMap-writer role setting changed) and the account is unlabelled, the controller records the same event and leaves the RoleBinding on its old role; the sweep removes it after the run. An explicit `spec.execution.job.serviceAccountName` is not affected: the controller binds nothing to it, and the operator who names it manages its RBAC.

The controller also removes its runner and agent-executor caller ClusterRoleBindings, and with them the account's ConfigMap-writer and agent user RoleBindings, once their ServiceAccount no longer exists, or exists without the label and no live run uses it. The sweep finds accounts through those ClusterRoleBindings, so a writer RoleBinding whose ClusterRoleBindings are already gone stays until the next run on that account or until the account is deleted. A sweep runs when a controller replica becomes leader and every 10 minutes after, so a binding is removed within about 10 minutes plus one pass after its ServiceAccount, or that ServiceAccount's namespace, is deleted. The sweep keeps a binding to an unlabelled ServiceAccount while a non-terminal run uses it, so a stuck run keeps it until the run reaches a terminal phase or its runner Job and pod finish. The sweep counts a run as using an account only through the run's own runner Job (or a pod of it) whose pod template runs as that account, so changing the `workflowRunner.serviceAccountName` setting does not drop the bindings of a run that is still running. See the [upgrade note](../../docs/user/upgrades/runner-serviceaccount-label.md).

The sweep finds accounts only through ClusterRoleBindings labelled `app.kubernetes.io/part-of: ottoflow` with no `app.kubernetes.io/component` label, one ServiceAccount subject and a name of the form `ottoflow-runner-<namespace>-<sa>` or `ottoflow-agent-executor-caller-<namespace>-<sa>`. When it removes an account's bindings, it deletes each binding of those two names, and the account's ConfigMap-writer and agent user RoleBindings, that is labelled `app.kubernetes.io/part-of: ottoflow` and has that account as its only subject. At that step it does not check the `app.kubernetes.io/component` label, so that label keeps a binding out of the search for accounts but does not stop its deletion. Do not hand-create bindings of those names with the `part-of` label, for example for an explicit `spec.execution.job.serviceAccountName`. With `rbac.create=false`, the controller's role must grant these for the sweep to work: `list`, `watch` and `delete` on ClusterRoleBindings, `get` on ServiceAccounts, `list` and `get` on Jobs, `list` on Pods, and `get` on WorkflowRuns. If you pass `--runner-configmap-writer-cluster-role` or `--runner-agent-user-cluster-role` yourself, it also needs `list`, `watch` and `delete` on RoleBindings.

**Breaking change:** the agent-executor and MCP caller gates check `invoke` on `callers.gate.ottoflow.nirmata.io/<name>` instead of `get` on `configmaps/<name>`; the new serve-a2a gate checks `invoke` only.
- Chart roles: for this release the MCP and agent-executor caller ClusterRoles grant both rules, so a server still on an older image keeps accepting chart-bound callers while it rolls; new images ignore the `configmaps` rule. The `configmaps` rule is removed in the next release.
- serve-a2a: images in v0.1.1, v0.1.2 and v5.0.0-rc.1 accepted unauthenticated A2A calls. After upgrading, every caller gets 401 until it presents a token and is bound to `a2a-caller`, and a pinned `serveA2A.image.tag` (or `fullOverride`) keeps the older image without the gate. Pods roll when the controller re-upserts the Agent (controller start or within 10 minutes).
- Pinned images: before upgrading to the next release, make sure no `image.tag` or `image.fullOverride` under `controller` or `agentExecutor` pins an image older than this release, because an older image still checks `configmaps/<name>`.
- Hand-written Roles on `configmaps/<caller>` must be re-granted with verb `invoke` on `callers.gate.ottoflow.nirmata.io`.
- Creating a RoleBinding to a caller ClusterRole needs `bind` on that ClusterRole or every permission it grants. A namespace `admin` lacks `invoke`, so a cluster administrator creates the binding (the controller makes the agent-executor runner bindings itself).

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: my-a2a-caller
rules:
  - apiGroups: ["gate.ottoflow.nirmata.io"]
    resources: ["callers"]
    resourceNames: ["a2a-caller"]
    verbs: ["invoke"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: my-a2a-caller
  namespace: <workflow-namespace>
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: my-a2a-caller}
subjects:
  - {kind: ServiceAccount, name: <caller-sa>, namespace: <caller-sa-namespace>}
```

For MCP and agent-executor, bind `<fullname>-mcp-caller` or `<fullname>-agent-executor-caller` the same way, but put the RoleBinding in the namespace the server checks: the release namespace (`agentExecutor.callerNamespace` defaults to it; MCP uses `--mcp-caller-namespace`), not the Workflow's namespace.

None of the four `extraResources` lists may grant `secrets` (or `*`): the chart fails the render, because each list reaches the controller's own identity. Grant Secret access through `rbac.secretAccess.<component>` instead (see `docs/user/rbac-secret-access.md`).

The controller's `ottoflow-role:core` ClusterRole grants `delete` on ClusterRoleBindings (needed to recreate a managed binding when its role changes — RoleRef is immutable, so a role change is delete-and-recreate) and `bind` scoped to the runner ClusterRole name (needed so the controller can create ClusterRoleBindings referencing it, including when `rbac.runnerClusterRole.extraResources` grants verbs the controller itself doesn't hold — Kubernetes' RBAC escalation check allows `bind` as an alternative to holding every referenced permission). **Blast radius:** the `delete` grant on ClusterRoleBindings is cluster-wide, so a compromised controller could delete any ClusterRoleBinding in the cluster; it is a standing grant (the controller checks the part-of label in code), used to migrate a managed binding and to remove the bindings of a runner ServiceAccount that no longer exists or lacks the `app.kubernetes.io/part-of: ottoflow` label, and no removal is planned.

#### RBAC Customization

OttoFlow uses [Kubernetes ClusterRole aggregation](https://kubernetes.io/docs/reference/access-authn-authz/rbac/#aggregated-clusterroles) to allow easy extension of permissions. The controller has four aggregated ClusterRoles:

1. **Core ClusterRole** (`ottoflow-role:core`): OttoFlow-specific permissions (CRDs, ConfigMaps, Jobs)
2. **View ClusterRole** (`ottoflow-role:view`): Read permissions for standard Kubernetes resources
3. **Additional ClusterRole** (`ottoflow-role:additional`): Custom resources and additional permissions
4. **Runner ClusterRole** (`ottoflow-role:runner`, aggregated into `ottoflow-runner-role`): Least-privilege permissions bound to workflow runner Jobs, kept separate from the controller's own `ottoflow-role`

To extend permissions, you can either:

**Option 1: Use Helm values** (recommended for simple cases)

```yaml
rbac:
  viewClusterRole:
    extraResources:
      - apiGroups:
          - mycompany.com
        resources:
          - myresources
        verbs:
          - get
          - list
          - watch
```

**Option 2: Create a custom ClusterRole** (recommended for complex cases)

Create a ClusterRole with **both** the aggregation label `rbac.ottoflow.io/aggregate-to-controller: "true"` and `rbac.ottoflow.io/aggregate-instance: <chart-fullname>` — `<chart-fullname>` is the same name that prefixes this install's `<release>-role` / `<release>-runner-role` ClusterRoles (see the `jsonpath` command below for how to read the exact value):

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: ottoflow:custom-resources
  labels:
    rbac.ottoflow.io/aggregate-to-controller: "true"
    rbac.ottoflow.io/aggregate-instance: <chart-fullname>
rules:
  - apiGroups:
      - mycompany.com
    resources:
      - myresources
    verbs:
      - get
      - list
      - watch
      - create
      - update
      - patch
      - delete
```

The permissions will automatically be aggregated into the main `<release>-role` ClusterRole. `<release>-role` and `<release>-runner-role` are both named from the chart's **fullname** — by default the release name, but overridable via `fullnameOverride`/`nameOverride`, so it is not always the literal name you passed to `helm install`.

To aggregate into the runner role instead, label the custom ClusterRole with **both** `rbac.ottoflow.io/aggregate-to-runner: "true"` **and** `rbac.ottoflow.io/aggregate-instance: <chart-fullname>`. The runner role only aggregates fragments from its own Helm release (so multiple OttoFlow installs on one cluster stay isolated), aggregating into that release's `<release>-runner-role`.

**Verifying Aggregation**

To verify that permissions have been aggregated:

```bash
kubectl get clusterrole <release>-role -o yaml
kubectl get clusterrole <release>-runner-role -o yaml
```

To read the exact `aggregate-instance` value this install expects on custom ClusterRoles:

```bash
kubectl get clusterrole <release>-runner-role -o jsonpath='{.aggregationRule.clusterRoleSelectors[0].matchLabels.rbac\.ottoflow\.io/aggregate-instance}'
```

You should see the aggregated rules from all ClusterRoles with the matching label.

### Validating Webhook Parameters

The chart installs a `ValidatingWebhookConfiguration` that rejects malformed `Workflow`,
`WorkflowRun`, `Agent`, and `MCPServer` resources at admission time. TLS is handled by the
controller's internal cert manager — no cert-manager installation or user-supplied
certificates are required.

| Parameter | Description | Default |
|-----------|-------------|---------|
| `webhook.enabled` | Install the ValidatingWebhookConfiguration | `true` |
| `webhook.failurePolicy` | `Fail` rejects the request when the webhook is unreachable or errors; `Ignore` admits it | `Fail` |
| `webhook.timeoutSeconds` | Admission request timeout | `10` |
| `webhook.caBundle` | Override the CA bundle in the VWC (e.g. custom PKI). When empty, the controller patches it from its internal CA | `""` |
| `webhook.annotations` | Extra annotations on the ValidatingWebhookConfiguration | `{}` |

#### Choosing a failurePolicy

The default `Fail` trades availability for correctness. While the controller is unavailable
(upgrade, eviction, crash loop), `CREATE` and `UPDATE` on the four OttoFlow kinds are rejected
until it recovers. The blast radius is limited to those kinds — the webhook matches only the
`ottoflow.nirmata.io` API group, so nothing else in the cluster is affected.

Choose `Ignore` to invert that tradeoff — useful in a single-replica development cluster where
restarts are frequent. Invalid resources are then admitted whenever the webhook is unreachable
and surface as run-time failures instead of at `kubectl apply`:

```bash
# relax to fail-open
helm upgrade ottoflow ./charts/ottoflow -n ottoflow --set webhook.failurePolicy=Ignore

# or skip admission validation entirely
helm upgrade ottoflow ./charts/ottoflow -n ottoflow --set webhook.enabled=false
```

### Network Policy Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `networkPolicy.create` | Create NetworkPolicy | `true` |
| `networkPolicy.egress` | Egress rules (Helm replaces this list; see [Network Policy egress](#network-policy-egress)) | See values.yaml |

### Namespace Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `namespace.name` | Override namespace (if not set, uses `--namespace` from helm) | `""` |

## Examples

### Install with Custom Image

```yaml
controller:
  image:
    registry: ghcr.io/nirmata/ottoflow
    repository: controller
    tag: v1.0.0-alpha
```

### Install with Resource Limits

```yaml
controller:
  resources:
    limits:
      cpu: 2000m
      memory: 512Mi
    requests:
      cpu: 500m
      memory: 256Mi
```

### Install with Node Selector

```yaml
controller:
  nodeSelector:
    kubernetes.io/os: linux
    kubernetes.io/arch: amd64
```

### Install with Tolerations

```yaml
controller:
  tolerations:
  - key: "node-role.kubernetes.io/control-plane"
    operator: "Exists"
    effect: "NoSchedule"
```

### Install with Affinity

```yaml
controller:
  affinity:
    podAntiAffinity:
      preferredDuringSchedulingIgnoredDuringExecution:
      - weight: 100
        podAffinityTerm:
          labelSelector:
            matchExpressions:
            - key: app.kubernetes.io/name
              operator: In
              values:
              - ottoflow
          topologyKey: kubernetes.io/hostname
```

### Install with extra controller args (e.g. Prometheus)

```yaml
controller:
  args:
  - --leader-elect
  - --prometheus-url=http://localhost:9090
```

### Install with Custom Service Account

```yaml
controller:
  serviceAccount:
    create: false
    name: my-custom-service-account
```

### Disable Network Policy

```yaml
networkPolicy:
  create: false
```

### Network Policy egress

Helm replaces a list value instead of merging it. If you set `networkPolicy.egress`, your list replaces the chart defaults, so copy the defaults from `values.yaml` and add this rule for the API server's endpoint port, or the controller cannot reach the API server on clusters where that port is not 443 (for example kind, kubeadm, k3s and RKE2 use 6443; minikube uses 8443):

```yaml
networkPolicy:
  egress:
    - ports:
        - protocol: TCP
          port: 6443
```

## Upgrading

Helm never upgrades CRDs, and any release can add CRD fields. Before every `helm upgrade`, apply the CRDs for the version you are upgrading to:

```bash
helm show crds oci://ghcr.io/nirmata/ottoflow --version <the version you are upgrading to> | kubectl apply --server-side --force-conflicts -f -
```

To check whether the cluster's CRDs are current, see [Check whether the CRDs are current](../../docs/user/upgrades/crds-before-every-upgrade.md#check-whether-the-crds-are-current).

Then upgrade:

```bash
# Upgrade, keeping the release's stored values
helm upgrade ottoflow oci://ghcr.io/nirmata/ottoflow --version <the version you are upgrading to> --namespace ottoflow

# Upgrade with custom values
helm upgrade ottoflow ./charts/ottoflow -f my-values.yaml --namespace ottoflow
```

Upgrading from an earlier chart version? Read the [upgrade notes](../../docs/user/upgrades/), starting with [stricter chart values schema](../../docs/user/upgrades/stricter-chart-values-schema.md).

### Runner RBAC change (least-privilege runner role)

Workflow runner Jobs now default to a per-workflow ServiceAccount bound to a narrowed `<release>-runner-role` ClusterRole, instead of the controller's own ServiceAccount and `<release>-role`. This is a **breaking change** for any install that relied on runner Jobs implicitly holding full controller privileges (for example, custom steps that write ServiceAccounts or ClusterRoleBindings).

- **Escape hatch**: to restore the previous behavior, set **both** `workflowRunner.serviceAccountName` to the controller's ServiceAccount name **and** `workflowRunner.clusterRole=<release>-role`. Setting the ServiceAccount name alone is not enough for runners in other namespaces: the controller's existing ClusterRoleBinding to `<release>-role` names a subject by ServiceAccount name *and* namespace (the controller's own install namespace), so it only auto-applies when the runner SA of the same name happens to live in that same namespace — everywhere else you also need `workflowRunner.clusterRole=<release>-role` so the controller binds the runner SA to it explicitly. That account must carry `app.kubernetes.io/part-of: ottoflow` (see the [upgrade note](../../docs/user/upgrades/runner-serviceaccount-label.md)).
- **In-flight runner Jobs**: the controller keeps the legacy binding while a live (non-terminal) WorkflowRun in the binding's `<namespace>` still has a runner pod or unfinished runner Job using that ServiceAccount, re-checks only when it starts, and logs the binding, the pods and the Jobs; remove it with `kubectl delete clusterrolebinding <name from that log line>` once those runs finish. So one long-running run keeps it across every leader start while the run is live. Another release's idle binding of the same name on the same role is still deleted, and that release recreates it on its next run.
- **Legacy ClusterRoleBinding is removed by the controller at startup when it can be identified safely; otherwise clean it up manually.** Before this change, the default runner ServiceAccount was the controller's own `controller-manager`; after it, the default is a per-workflow `<workflow>-runner` name. The pre-upgrade binding (e.g. `ottoflow-runner-<namespace>-controller-manager`) matches no derived name anymore and is never revisited by the reconciler. The elected leader deletes it once at startup only when all of these hold: the chart passed `--legacy-runner-cluster-role` and `--legacy-runner-service-account`, the binding is not a chart-managed one (label `app.kubernetes.io/component=rbac`), the binding's roleRef is exactly `<release>-role`, its single subject is the controller's own ServiceAccount (`controller.serviceAccount.name`, default `controller-manager`) with binding name `ottoflow-runner-<namespace>-<serviceAccount>`, and that subject is not the configured `workflowRunner.serviceAccountName`, no live run uses that subject (see the in-flight bullet). Anything else (non-chart installs, `rbac.create=false`, an older controller image) stays on the review-then-delete command below, unless the runner binding sweep removes it (see [Runner ServiceAccount label](#runner-serviceaccount-label)). With `rbac.create=false` the chart does not pass these flags, so the cleanup is off. With `rbac.create=true` the chart passes them, so an older controller image pinned through `controller.image.tag` exits at flag parse; upgrade the image with the chart. To keep the old binding (for example for audit), remove its `app.kubernetes.io/part-of=ottoflow` label, or set its `app.kubernetes.io/component` label to `rbac`, before upgrading.
- **Orphaned RBAC objects**: in the common case (a per-workflow ServiceAccount in the same namespace as its Workflow, with no `workflowRunner.serviceAccountName` override), the runner ServiceAccount now carries an `ownerReference` to its Workflow and is garbage-collected automatically when the Workflow is deleted. The ClusterRoleBinding remains cluster-scoped and is never owned by a namespaced Workflow; the runner binding sweep removes it after its ServiceAccount is deleted (see [Runner ServiceAccount label](#runner-serviceaccount-label)). Runner ServiceAccounts for Workflows in a different namespace than their WorkflowRuns, or when `workflowRunner.serviceAccountName` is set to a shared name, are also not owned and still accumulate.
- **Label existing runner ServiceAccounts before upgrading.** A derived or shared runner account you created yourself must carry `app.kubernetes.io/part-of: ottoflow`, or runs on it fail with `RunnerServiceAccountNotManaged`; see the [upgrade note](../../docs/user/upgrades/runner-serviceaccount-label.md).

#### Cleaning up runner RBAC objects

**Do not run `kubectl delete clusterrolebinding -l app.kubernetes.io/part-of=ottoflow`** — every chart-managed ClusterRoleBinding (`<release>-rolebinding`, `<release>-agent-executor-rolebinding`, `<release>-agent-executor-caller-controller`) carries this same label, so that command deletes the chart's own bindings along with the per-runner ones you actually want to remove.

Review first: the controller-created per-runner and per-runner-caller bindings each have a `<namespace>` segment in their name, which the three chart-managed bindings above do not.

```bash
# Chart-managed bindings (NEVER delete): <release>-rolebinding,
# <release>-agent-executor-rolebinding, <release>-agent-executor-caller-controller.
# Review controller-created per-runner bindings (each contains a <namespace> segment):
kubectl get clusterrolebinding -l app.kubernetes.io/part-of=ottoflow -o name \
  | grep -E '/(ottoflow-runner-|ottoflow-agent-executor-caller-)' \
  | grep -vE '/ottoflow-agent-executor-caller-controller$'
```

Once you've confirmed every listed name contains a `<namespace>` segment (i.e. none of them are the three chart-managed bindings), delete them:

```bash
kubectl get clusterrolebinding -l app.kubernetes.io/part-of=ottoflow -o name \
  | grep -E '/(ottoflow-runner-|ottoflow-agent-executor-caller-)' \
  | grep -vE '/ottoflow-agent-executor-caller-controller$' \
  | xargs -r kubectl delete
```

The controller hard-codes the `ottoflow-` prefix of these binding names, so use both `grep` patterns above unchanged whatever `fullnameOverride` is.

Then remove the corresponding orphaned ServiceAccounts per namespace, filtering similarly by name or age before deleting in a shared cluster, since the same label is applied to all OttoFlow-managed objects:

```bash
kubectl get serviceaccount -n <namespace> -l app.kubernetes.io/part-of=ottoflow
```

### Custom aggregated ClusterRoles must be labeled for their release

The aggregation selectors for both `<release>-role` (controller) and
`<release>-runner-role` now require a per-release match label in addition to the
`rbac.ottoflow.io/aggregate-to-controller` / `rbac.ottoflow.io/aggregate-to-runner`
label, so that multiple OttoFlow installs on one cluster no longer aggregate each
other's custom ClusterRoles. The match label's value is the chart's **fullname**
(see the `jsonpath` command below to read the exact value for this install) —
the same name that prefixes `<release>-role` / `<release>-runner-role`.

**Action required if you maintain custom aggregated ClusterRoles.** A custom role
written for an earlier chart version with only:

    metadata:
      labels:
        rbac.ottoflow.io/aggregate-to-controller: "true"

will **silently stop aggregating** after `helm upgrade` — its permissions simply
disappear from `<release>-role`, with no error emitted. Add the release match label:

    metadata:
      labels:
        rbac.ottoflow.io/aggregate-to-controller: "true"
        rbac.ottoflow.io/aggregate-instance: <chart-fullname>

To read the exact value this install expects:

    kubectl get clusterrole <release>-runner-role -o jsonpath='{.aggregationRule.clusterRoleSelectors[0].matchLabels.rbac\.ottoflow\.io/aggregate-instance}'

(Use `rbac.ottoflow.io/aggregate-to-runner: "true"` for the runner role.) Verify
after upgrading:

    kubectl get clusterrole <release>-role -o yaml         # controller aggregate
    kubectl get clusterrole <release>-runner-role -o yaml  # runner aggregate

If a custom role's rules are missing from the output, it is not labeled for this
release.

### Runner Secret copies of TLS Secrets

A run whose Secret volume names a `kubernetes.io/tls` Secret that is only found in
a namespace set by `--namespace` or `--agent-executor-namespace` now fails with
`Failed to prepare runner secrets`. Either create your own Secret in the run's
namespace, or remove the volume if it names one of OttoFlow's certificate Secrets.
For copies left in run namespaces by earlier releases, see
[the agent-executor CA reaches tenant namespaces as a ConfigMap, not a Secret](../../docs/user/rbac-secret-access.md#the-agent-executor-ca-reaches-tenant-namespaces-as-a-configmap-not-a-secret).

## CRD Management

CRDs are included in the `crds/` directory and will be installed automatically when you install the chart. 

**Important Notes:**
- CRDs are **generated from Go code** in `api/` using `controller-gen`
- CRDs in `config/crd/bases/` are the **source of truth** (generated by `make manifests`)
- CRDs in `charts/ottoflow/crds/` are **synced** from `config/crd/bases/` (via `make sync-crds`)
- CRDs in the `crds/` directory are installed **before** any templates
- Helm **does not upgrade** CRDs - apply them yourself on every upgrade, before `helm upgrade` (see [Upgrading](#upgrading))
- CRDs are **not removed** when uninstalling the chart (by design, to prevent data loss)

### Syncing CRDs

CRDs are automatically synced when running `make manifests`. To sync manually:

```bash
# Generate CRDs from Go code
make manifests

# Or sync existing CRDs to chart
make sync-crds
```

**Do not edit CRDs in `charts/ottoflow/crds/` directly** - they will be overwritten on sync.

### Skip CRD Installation

Helm installs everything in `crds/` by default, and there is no chart value to turn that off. If CRDs are managed separately (e.g., via GitOps or by hand), apply them yourself and pass Helm's own flag:

```bash
# Install CRDs manually from source
kubectl apply --server-side --force-conflicts -f config/crd/bases/

# Or from chart (after syncing)
kubectl apply --server-side --force-conflicts -f charts/ottoflow/crds/

# Then install chart, skipping the crds/ directory
helm install ottoflow ./charts/ottoflow --namespace ottoflow --create-namespace \
  --skip-crds
```

## Uninstallation

```bash
# Uninstall OttoFlow
helm uninstall ottoflow --namespace ottoflow

# Note: CRDs are not removed by default. To remove CRDs manually:
kubectl delete crd workflows.ottoflow.nirmata.io
kubectl delete crd workflowruns.ottoflow.nirmata.io
kubectl delete crd agents.ottoflow.nirmata.io
kubectl delete crd mcpservers.ottoflow.nirmata.io
kubectl delete crd steptemplates.ottoflow.nirmata.io
```

## Troubleshooting

### Check Pod Status

```bash
kubectl get pods --namespace ottoflow -l control-plane=controller-manager
```

### View Controller Logs

```bash
kubectl logs --namespace ottoflow -l control-plane=controller-manager --tail=50
```

### Check RBAC

```bash
kubectl get clusterrole,clusterrolebinding --namespace ottoflow
```

### Verify CRDs

```bash
kubectl get crds | grep ottoflow.nirmata.io
```

## Support

For issues and questions:
- GitHub Issues: https://github.com/nirmata/ottoflow/issues
- Documentation: https://github.com/nirmata/ottoflow/docs

## License

BUSL-1.1, see [LICENSE.md](../../LICENSE.md) and [LICENSING-FAQ.md](../../LICENSING-FAQ.md).
