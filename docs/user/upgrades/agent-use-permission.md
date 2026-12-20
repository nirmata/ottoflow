# Upgrading: the agent-executor checks `use` on Agents

**An `agentRef` step fails with `403` after upgrade when its runner may not use Agents in the
Agent's namespace.**

The agent-executor now checks that the caller may `use` `agents.ottoflow.nirmata.io` in the
Agent's namespace. The controller grants this to each runner ServiceAccount it manages, in the
run's own namespace only, so a same-namespace `agentRef` needs no change. Check these cases before
you upgrade:

- **An `agentRef.namespace` that names another namespace:** add a RoleBinding to
  `ottoflow-agent-user` in the Agent's namespace for the runner ServiceAccount.
- **A `workflowRef` step whose sub-workflow lives in another namespace:** the sub-workflow runs in
  the same runner Job as a child run in the sub-workflow's namespace, and an `agentRef` without a
  `namespace` defaults to that namespace. A run in `team-a` whose sub-workflow lives in `shared`
  needs `use` on Agents in `shared`.
- **A run with an explicit `spec.execution.job.serviceAccountName`:** the controller binds nothing
  to that account, so grant it `use` on Agents in each namespace whose Agents it runs, including
  the run's own.
- **`rbac.create=false`:** the chart renders no `ottoflow-agent-user` role. Create a ClusterRole
  with `use` on `agents.ottoflow.nirmata.io`, pass it with `--runner-agent-user-cluster-role`, and
  let the controller `bind` it.

Upgrade the controller and agent-executor images with the chart: an older controller image exits
at the new `--runner-agent-user-cluster-role` flag.
An agent step that starts after the new agent-executor rolls out but before the controller first
reconciles its run can fail with `403`. Re-run it.

See [Use an Agent in another namespace](../rbac-secret-access.md#use-an-agent-in-another-namespace)
for the RoleBinding to add.
