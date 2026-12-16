/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package chart

import (
	"slices"
	"strings"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
)

const (
	agentUserFlag = "--runner-agent-user-cluster-role"
	agentUserRole = "ottoflow-agent-user"
)

func TestRunnerAgentUser_RoleFlagAndBind(t *testing.T) {
	docs := renderDocs(t)
	roles := renderedClusterRoles(t, docs)
	user, ok := roles[agentUserRole]
	if !ok {
		t.Fatalf("ClusterRole %s not rendered", agentUserRole)
	}
	if user.Labels[aggregateToRunnerLabel] != "" {
		t.Errorf("agent user role must not aggregate to the runner role: %v", user.Labels)
	}
	if len(user.Rules) != 1 || !ruleIs(user.Rules[0], "ottoflow.nirmata.io", "agents", "", "use") {
		t.Fatalf("agent user rules = %+v, want use agents.ottoflow.nirmata.io", user.Rules)
	}
	if !strings.Contains(controllerDeployment(t, docs), agentUserFlag+"="+agentUserRole) {
		t.Errorf("controller Deployment lacks %s=%s", agentUserFlag, agentUserRole)
	}
	// The controller holds no "use" on Agents, so it needs bind on the role to create the RoleBindings.
	canBind := slices.ContainsFunc(roles["ottoflow-role:core"].Rules, func(r rbacv1.PolicyRule) bool {
		return slices.Contains(r.Resources, "clusterroles") && slices.Contains(r.Verbs, "bind") &&
			slices.Contains(r.ResourceNames, agentUserRole)
	})
	if !canBind {
		t.Errorf("controller role lacks bind on %s", agentUserRole)
	}
}

func TestRunnerAgentUser_NotRenderedWithoutRBACOrAgentExecutor(t *testing.T) {
	for name, args := range map[string][]string{
		"rbac.create=false": {"--set", "rbac.create=false", "--set", "workflowRunner.clusterRole=ext-runner"},
		"agentExecutor off": {"--set", "agentExecutor.enabled=false"},
	} {
		t.Run(name, func(t *testing.T) {
			docs := renderDocs(t, args...)
			if _, ok := renderedClusterRoles(t, docs)[agentUserRole]; ok {
				t.Error("agent user ClusterRole rendered")
			}
			if strings.Contains(controllerDeployment(t, docs), agentUserFlag) {
				t.Errorf("controller Deployment passes %s", agentUserFlag)
			}
		})
	}
}
