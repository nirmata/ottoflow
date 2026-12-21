/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package executor

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
)

const templateSecretValue = "super-secret-token"

func sensitiveTemplate(namespace string) *ottoflowv1alpha1.StepTemplate {
	return &ottoflowv1alpha1.StepTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: "tpl", Namespace: namespace},
		Spec: ottoflowv1alpha1.StepTemplateSpec{
			Step: ottoflowv1alpha1.StepTemplateStep{
				Outputs: []ottoflowv1alpha1.Output{
					{Name: "apiToken", Expression: `"` + templateSecretValue + `"`, Sensitive: true},
					{Name: "label", Expression: `"public-label"`},
				},
			},
		},
	}
}

// A sensitive:true output declared in a StepTemplate must be redacted in the audit snapshot,
// the same as one declared in the Workflow. The snapshot is a ConfigMap in the run's namespace.
func TestAuditSnapshotRedactsSensitiveStepTemplateOutputs(t *testing.T) {
	cases := map[string]struct {
		step      ottoflowv1alpha1.Step
		templates func() []client.Object
	}{
		"stepTemplateRef": {
			step:      ottoflowv1alpha1.Step{Name: "t1", StepTemplateRef: &ottoflowv1alpha1.StepTemplateRef{Name: "tpl"}},
			templates: func() []client.Object { return []client.Object{sensitiveTemplate("default")} },
		},
		"stepTemplateRef in another namespace": {
			step:      ottoflowv1alpha1.Step{Name: "t1", StepTemplateRef: &ottoflowv1alpha1.StepTemplateRef{Name: "tpl", Namespace: "shared"}},
			templates: func() []client.Object { return []client.Object{sensitiveTemplate("shared")} },
		},
		"forEach stepTemplateRef": {
			step: ottoflowv1alpha1.Step{Name: "t1", ForEach: &ottoflowv1alpha1.StepForEach{
				Items:           `[1, 2]`,
				StepTemplateRef: &ottoflowv1alpha1.StepForEachTemplateRef{Name: "tpl"},
			}},
			templates: func() []client.Object { return []client.Object{sensitiveTemplate("default")} },
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			wr := &ottoflowv1alpha1.WorkflowRun{
				ObjectMeta: metav1.ObjectMeta{Name: "audit-tpl-run", Namespace: "default", UID: types.UID("uid-audit-tpl")},
				Spec:       ottoflowv1alpha1.WorkflowRunSpec{WorkflowRef: ottoflowv1alpha1.WorkflowRef{Name: "wf"}},
				Status:     ottoflowv1alpha1.WorkflowRunStatus{Phase: ottoflowv1alpha1.WorkflowRunPhasePending},
			}
			k8s := fake.NewClientBuilder().WithScheme(newTestScheme()).WithStatusSubresource(wr).
				WithObjects(append(tc.templates(), wr)...).Build()
			exec, err := NewWorkflowExecutorWithMetrics(k8s, nil, nil, nil, wr, 0, 5, nil)
			if err != nil {
				t.Fatalf("NewWorkflowExecutorWithMetrics: %v", err)
			}
			exec.SetCheckpointManager(NewCheckpointManager(k8s, wr))
			wf := &ottoflowv1alpha1.Workflow{
				ObjectMeta: metav1.ObjectMeta{Name: "wf", Namespace: "default"},
				Spec:       ottoflowv1alpha1.WorkflowSpec{Steps: []ottoflowv1alpha1.Step{tc.step}},
			}
			if err := exec.ExecuteWorkflow(ctx, wf, wr); err != nil {
				t.Fatalf("ExecuteWorkflow: %v", err)
			}
			if wr.Status.Phase != ottoflowv1alpha1.WorkflowRunPhaseSucceeded {
				t.Fatalf("phase = %s, want Succeeded", wr.Status.Phase)
			}
			cm := &corev1.ConfigMap{}
			if err := k8s.Get(ctx, client.ObjectKey{Name: wr.Status.AuditSnapshotConfigMap, Namespace: wr.Namespace}, cm); err != nil {
				t.Fatalf("audit snapshot ConfigMap: %v", err)
			}
			snapshot := cm.Data["snapshot"]
			if strings.Contains(snapshot, templateSecretValue) {
				t.Errorf("audit snapshot holds the raw value of a sensitive template output:\n%s", snapshot)
			}
			// The snapshot is JSON, which escapes < and >, so look for the placeholder in the decoded value.
			var saved CheckpointSnapshot
			if err := json.Unmarshal([]byte(snapshot), &saved); err != nil {
				t.Fatalf("decoding the audit snapshot: %v", err)
			}
			if !containsValue(saved.Context, sensitiveRedactedPlaceholder) {
				t.Errorf("audit snapshot has no %q placeholder:\n%s", sensitiveRedactedPlaceholder, snapshot)
			}
			if !strings.Contains(snapshot, "public-label") {
				t.Errorf("audit snapshot lost the non-sensitive output:\n%s", snapshot)
			}
		})
	}
}

// containsValue reports whether want appears anywhere in the decoded JSON value v.
func containsValue(v interface{}, want string) bool {
	switch val := v.(type) {
	case string:
		return val == want
	case map[string]interface{}:
		for _, nv := range val {
			if containsValue(nv, want) {
				return true
			}
		}
	case []interface{}:
		for _, nv := range val {
			if containsValue(nv, want) {
				return true
			}
		}
	}
	return false
}
