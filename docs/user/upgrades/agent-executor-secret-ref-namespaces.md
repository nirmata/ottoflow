# Upgrading: the agent-executor checks the namespace of MCPServer Secrets

**An `agentRef` step whose MCPServer reads a Secret from a namespace listed in the controller's
`--secret-ref-allowed-namespaces` fails after upgrade until the agent-executor gets the same list.**

The agent-executor now applies the Secret reference namespace policy each time it reads an
MCPServer's Secret (`spec.auth.secretRef`, `spec.auth.oauth2.clientCredentialsRef`,
`spec.auth.oauth2.clientSecretRef`, `spec.env[].valueFrom.secretKeyRef`): the Secret must be in the
caller's namespace, which for a runner is its WorkflowRun's namespace, or in the agent-executor's
own `--secret-ref-allowed-namespaces`. The controller already applied this rule when a run starts.

- **You pass `--secret-ref-allowed-namespaces` to the controller:** pass the same list to the
  agent-executor, with `agentExecutor.args` or `SECRET_REF_ALLOWED_NAMESPACES` in
  `agentExecutor.env`:

  ```yaml
  agentExecutor:
    args:
      - --secret-ref-allowed-namespaces=shared-mcp-credentials
  ```

  An agent-executor you deploy yourself for Agents that set `spec.serviceName` or `spec.serviceNamespace`
  needs the same list.

- **You don't:** nothing changes. The controller already refused a run whose MCPServer Secret is
  outside the run's namespace.

A refused read fails the step with a message that names the MCPServer, the Secret and the flag to
set. See [MCP tool credentials in another namespace](../rbac-secret-access.md#mcp-tool-credentials-in-another-namespace).
