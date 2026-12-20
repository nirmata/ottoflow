/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package controller

import (
	"context"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
)

const agentUserRole = "ottoflow-agent-user"

func agentUserReconciler(c client.Client) *WorkflowRunReconciler {
	return &WorkflowRunReconciler{Client: c, Scheme: unitTestScheme, RunnerConfig: RunnerConfig{
		RunnerClusterRole: "ottoflow-role", AgentExecutorCallerRole: "caller-role", RunnerAgentUserRole: agentUserRole,
	}}
}

func getAgentUserBinding(c client.Client) (*rbacv1.RoleBinding, error) {
	rb := &rbacv1.RoleBinding{}
	key := types.NamespacedName{Namespace: cmWriterNS, Name: runnerAgentUserBindingName(cmWriterSA)}
	return rb, c.Get(context.Background(), key, rb)
}

func agentUserRun() *ottoflowv1alpha1.WorkflowRun {
	return &ottoflowv1alpha1.WorkflowRun{ObjectMeta: metav1.ObjectMeta{Name: "run-1", Namespace: cmWriterNS}}
}

func TestEnsureRunnerAccess_AgentUserBindingCreatedAndIdempotent(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(unitTestScheme).WithObjects(cmWriterSAObj()).Build()
	r := agentUserReconciler(c)
	if err := r.ensureRunnerAccess(context.Background(), agentUserRun(), nil, cmWriterSA, false); err != nil {
		t.Fatal(err)
	}
	rb, err := getAgentUserBinding(c)
	if err != nil {
		t.Fatal(err)
	}
	if rb.RoleRef != (rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: agentUserRole}) {
		t.Errorf("roleRef = %+v", rb.RoleRef)
	}
	wantSubject := rbacv1.Subject{Kind: "ServiceAccount", Name: cmWriterSA, Namespace: cmWriterNS}
	if len(rb.Subjects) != 1 || rb.Subjects[0] != wantSubject {
		t.Errorf("subjects = %+v", rb.Subjects)
	}
	if len(rb.OwnerReferences) != 1 || rb.OwnerReferences[0].UID != cmWriterUID {
		t.Errorf("ownerRefs = %+v", rb.OwnerReferences)
	}
	if rb.Labels[ownerLabel] != ottoflowPartOf {
		t.Errorf("labels = %v", rb.Labels)
	}

	if err := r.ensureRunnerAccess(context.Background(), agentUserRun(), nil, cmWriterSA, false); err != nil {
		t.Fatal(err)
	}
	again, err := getAgentUserBinding(c)
	if err != nil {
		t.Fatal(err)
	}
	if again.ResourceVersion != rb.ResourceVersion {
		t.Errorf("second reconcile changed the binding: resourceVersion %s -> %s", rb.ResourceVersion, again.ResourceVersion)
	}
}

func TestEnsureRunnerAccess_AgentUserRoleUnsetSkips(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(unitTestScheme).WithObjects(cmWriterSAObj()).Build()
	r := agentUserReconciler(c)
	r.RunnerConfig.RunnerAgentUserRole = ""
	if err := r.ensureRunnerAccess(context.Background(), agentUserRun(), nil, cmWriterSA, false); err != nil {
		t.Fatal(err)
	}
	if _, err := getAgentUserBinding(c); !apierrors.IsNotFound(err) {
		t.Fatalf("binding created with the agent user role unset: err = %v", err)
	}
}

// Like the caller binding, none is created for an explicit spec.execution.job.serviceAccountName.
func TestEnsureRunnerAccess_ExplicitSA_NoAgentUserBinding(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(unitTestScheme).WithObjects(cmWriterSAObj()).Build()
	err := agentUserReconciler(c).ensureRunnerAccess(context.Background(), agentUserRun(), nil, cmWriterSA, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := getAgentUserBinding(c); !apierrors.IsNotFound(err) {
		t.Fatalf("binding created for explicit SA: err = %v", err)
	}
}

func TestRunnerBindingSweep_RemovesAgentUserBinding(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(unitTestScheme).WithObjects(cmWriterSAObj()).
		WithIndex(&corev1.Pod{}, "spec.serviceAccountName", func(o client.Object) []string {
			return []string{o.(*corev1.Pod).Spec.ServiceAccountName}
		}).Build()
	r := agentUserReconciler(c)
	if err := r.ensureRunnerAccess(context.Background(), agentUserRun(), nil, cmWriterSA, false); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(context.Background(), cmWriterSAObj()); err != nil {
		t.Fatal(err)
	}
	r.sweepRunnerBindings(context.Background())
	if _, err := getAgentUserBinding(c); !apierrors.IsNotFound(err) {
		t.Fatalf("agent user RoleBinding survived the sweep: err = %v", err)
	}
}

// A run whose Job was created before the agent-user binding existed still gets the binding.
func TestReconcile_ExistingJob_EnsuresAgentUserBinding(t *testing.T) {
	wr, objs := existingJobFixture(batchv1.JobStatus{Active: 1})
	c := fake.NewClientBuilder().WithScheme(unitTestScheme).WithStatusSubresource(wr).WithObjects(objs...).Build()
	if _, err := agentUserReconciler(c).Reconcile(context.Background(),
		ctrl.Request{NamespacedName: client.ObjectKeyFromObject(wr)}); err != nil {
		t.Fatal(err)
	}
	rb, err := getAgentUserBinding(c)
	if err != nil {
		t.Fatalf("agent-user binding not created for run with existing Job: %v", err)
	}
	if rb.RoleRef.Name != agentUserRole {
		t.Errorf("roleRef = %+v, want ClusterRole %s", rb.RoleRef, agentUserRole)
	}
}
