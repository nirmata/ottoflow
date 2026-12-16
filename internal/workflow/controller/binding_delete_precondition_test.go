/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package controller

import (
	"context"
	"errors"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// staleBindingRole is the roleRef name the stale bindings in these tests point at.
const staleBindingRole = "old-role"

// A binding is read from the manager's cache and checked for the part-of label before it is
// deleted to be recreated. If the label is removed after that read, a UID-only precondition
// still passes, so the controller deletes a binding it no longer manages. Each test removes the
// label inside Delete, after the read and the label check, and expects the delete to be refused
// with a conflict because the object changed.

// unlabelBeforeDelete returns a fake client whose first Delete removes the part-of label from the
// stored object, as another actor would between the controller's cached read and its delete.
func unlabelBeforeDelete(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	done := false
	return fake.NewClientBuilder().WithScheme(unitTestScheme).WithObjects(objs...).
		WithInterceptorFuncs(interceptor.Funcs{
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if !done {
					done = true
					live, ok := obj.DeepCopyObject().(client.Object)
					if !ok {
						t.Fatalf("%T is not a client.Object", obj)
					}
					if err := c.Get(ctx, client.ObjectKeyFromObject(obj), live); err != nil {
						t.Fatalf("get before delete: %v", err)
					}
					delete(live.GetLabels(), "app.kubernetes.io/part-of")
					if err := c.Update(ctx, live); err != nil {
						t.Fatalf("unlabel: %v", err)
					}
				}
				return c.Delete(ctx, obj, opts...)
			},
		}).Build()
}

func TestEnsureRunnerConfigMapWriter_RoleRefRecreateRefusedWhenBindingChangedSinceRead(t *testing.T) {
	stale := managedWriterBinding("ClusterRole", staleBindingRole, cmWriterUID)
	c := unlabelBeforeDelete(t, cmWriterSAObj(), stale)
	err := cmWriterReconciler(c, cmWriterRole).ensureRunnerConfigMapWriter(context.Background(), cmWriterNS, cmWriterSA, cmWriterUID)
	if !errors.Is(err, errRequeueRunnerAccess) {
		t.Fatalf("err = %v, want one wrapping errRequeueRunnerAccess", err)
	}
	rb, getErr := getWriterBinding(t, c)
	if getErr != nil {
		t.Fatalf("binding was deleted: %v", getErr)
	}
	if rb.RoleRef.Name != staleBindingRole {
		t.Errorf("roleRef = %q, want the binding left as it was", rb.RoleRef.Name)
	}
}

func TestReconcileExistingClusterRoleBinding_RecreateRefusedWhenBindingChangedSinceRead(t *testing.T) {
	existing := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "crb", Labels: map[string]string{ownerLabel: ottoflowPartOf}},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: staleBindingRole},
	}
	desired := existing.DeepCopy()
	desired.ResourceVersion = ""
	desired.RoleRef.Name = "new-role"
	c := unlabelBeforeDelete(t, existing)
	r := &WorkflowRunReconciler{Client: c, Scheme: unitTestScheme}

	var read rbacv1.ClusterRoleBinding
	if err := c.Get(context.Background(), client.ObjectKey{Name: "crb"}, &read); err != nil {
		t.Fatal(err)
	}
	err := r.reconcileExistingClusterRoleBinding(context.Background(), "runner ClusterRoleBinding", &read, desired)
	if !errors.Is(err, errRequeueRunnerAccess) {
		t.Fatalf("err = %v, want one wrapping errRequeueRunnerAccess", err)
	}
	var got rbacv1.ClusterRoleBinding
	if getErr := c.Get(context.Background(), client.ObjectKey{Name: "crb"}, &got); getErr != nil {
		t.Fatalf("binding was deleted: %v", getErr)
	}
	if got.RoleRef.Name != staleBindingRole {
		t.Errorf("roleRef = %q, want the binding left as it was", got.RoleRef.Name)
	}
}

func TestExposureReconcileRoleBinding_RecreateRefusedWhenBindingChangedSinceRead(t *testing.T) {
	stale := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: serveA2ARoleName, Namespace: "team-a", Labels: map[string]string{ownerLabel: ottoflowPartOf}},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "old-clusterrole"},
	}
	desired := stale.DeepCopy()
	desired.RoleRef.Name = "ottoflow-serve-a2a"
	c := unlabelBeforeDelete(t, stale)
	r := &WorkflowExposureReconciler{Client: c, Scheme: runtime.NewScheme()}

	if err := r.reconcileRoleBinding(context.Background(), desired); err == nil {
		t.Fatal("expected the delete to be refused with a conflict, got nil")
	}
	var got rbacv1.RoleBinding
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "team-a", Name: serveA2ARoleName}, &got); err != nil {
		t.Fatalf("binding was deleted: %v", err)
	}
	if got.RoleRef.Name != "old-clusterrole" {
		t.Errorf("roleRef = %q, want the binding left as it was", got.RoleRef.Name)
	}
}
