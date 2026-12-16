/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package executor

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
)

// A step output that is a CEL optional must be written to the workflow context
// as plain JSON-encodable data. An optional wrapping a map used to reach the
// context as map[interface{}]interface{}, which encoding/json cannot encode, so
// every later checkpoint save failed and was skipped.
func TestOptionalStepOutputIsCheckpointable(t *testing.T) {
	cases := []struct {
		name string
		expr string
		want interface{}
	}{
		{"plain map (control)", `{"a": 1}`, map[string]interface{}{"a": int64(1)}},
		{"optional.of(map)", `optional.of({"a": 1})`, map[string]interface{}{"a": int64(1)}},
		{"optional.of(list)", `optional.of([1, 2])`, []interface{}{int64(1), int64(2)}},
		{"optional.of(scalar)", `optional.of("x")`, "x"},
		{"optional.of(nested map)", `optional.of({"a": {"b": [1]}})`, map[string]interface{}{"a": map[string]interface{}{"b": []interface{}{int64(1)}}}},
		{"optional.none()", `optional.none()`, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			wr := newTestWorkflowRun("optional-output")
			k8s := fake.NewClientBuilder().WithScheme(newTestScheme()).WithStatusSubresource(wr).WithObjects(wr).Build()
			exec, err := NewWorkflowExecutor(k8s, wr)
			if err != nil {
				t.Fatalf("NewWorkflowExecutor: %v", err)
			}
			cm := exec.GetContextManager()
			if err := cm.InitializeContext(ctx, &ottoflowv1alpha1.Workflow{}, nil); err != nil {
				t.Fatalf("InitializeContext: %v", err)
			}
			step := ottoflowv1alpha1.Step{Name: "s", Outputs: []ottoflowv1alpha1.Output{{Name: "o", Expression: tc.expr}}}
			out, err := exec.celEvaluator.EvaluateStepOutputs(ctx, step, exec.celEvaluator.BuildVariableMap(cm.GetContext()))
			if err != nil {
				t.Fatalf("EvaluateStepOutputs: %v", err)
			}
			if !reflect.DeepEqual(out["o"], tc.want) {
				t.Errorf("output = %T(%#v), want %T(%#v)", out["o"], out["o"], tc.want, tc.want)
			}
			if err := cm.WriteStepOutputs(ctx, "s", out); err != nil {
				t.Fatalf("WriteStepOutputs: %v", err)
			}
			if _, err := marshalCheckpoint(CheckpointSnapshot{Context: cm.GetContext()}); err != nil {
				t.Errorf("marshalCheckpoint: %v", err)
			}
			if _, err := json.Marshal(cm.GetContext()); err != nil {
				t.Errorf("json.Marshal(context): %v", err)
			}
		})
	}
}

// An optional map output must not stop checkpointing for the rest of the run. Step 1 outputs
// optional.of({"a": 1}) and step 2 runs after it. The last checkpoint written must be the one
// after step 2 (a failed marshal skips the save, so it would stay at the previous step or be
// missing), and a fresh executor must resume from it and use the restored value.
func TestOptionalStepOutputDoesNotStopCheckpointing(t *testing.T) {
	ctx := context.Background()
	const uid = types.UID("run-uid-optional")
	newRun := func(phase ottoflowv1alpha1.WorkflowRunPhase, attempts int32) *ottoflowv1alpha1.WorkflowRun {
		return &ottoflowv1alpha1.WorkflowRun{
			ObjectMeta: metav1.ObjectMeta{Name: "optional-run", Namespace: "default", UID: uid},
			Spec: ottoflowv1alpha1.WorkflowRunSpec{
				WorkflowRef: ottoflowv1alpha1.WorkflowRef{Name: "wf"},
				Execution: &ottoflowv1alpha1.WorkflowRunExecutionSpec{
					Checkpointing: &ottoflowv1alpha1.CheckpointingConfig{Enabled: true},
				},
			},
			Status: ottoflowv1alpha1.WorkflowRunStatus{
				Phase:     phase,
				Execution: &ottoflowv1alpha1.WorkflowRunExecutionStatus{Attempts: attempts},
			},
		}
	}
	step1 := ottoflowv1alpha1.Step{Name: "step1", Outputs: []ottoflowv1alpha1.Output{{Name: "o", Expression: `optional.of({"a": 1})`}}}
	step2 := ottoflowv1alpha1.Step{Name: "step2", DependsOn: []string{"step1"}, Outputs: []ottoflowv1alpha1.Output{{Name: "b", Expression: `variables.o.a + 1`}}}
	step3 := ottoflowv1alpha1.Step{Name: "step3", DependsOn: []string{"step2"}, Outputs: []ottoflowv1alpha1.Output{{Name: "c", Expression: `variables.o.a + variables.b`}}}

	// First run: capture the checkpoint ConfigMap just before the finished run deletes it.
	var captured *corev1.ConfigMap
	wr := newRun(ottoflowv1alpha1.WorkflowRunPhasePending, 0)
	k8s := fake.NewClientBuilder().WithScheme(newTestScheme()).WithStatusSubresource(wr).WithObjects(wr).
		WithInterceptorFuncs(interceptor.Funcs{
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if cm, ok := obj.(*corev1.ConfigMap); ok {
					live := &corev1.ConfigMap{}
					if err := c.Get(ctx, client.ObjectKeyFromObject(cm), live); err == nil && live.Data["checkpoint"] != "" {
						captured = live
					}
				}
				return c.Delete(ctx, obj, opts...)
			},
		}).Build()
	exec, err := NewWorkflowExecutorWithMetrics(k8s, nil, nil, nil, wr, 0, 5, nil)
	if err != nil {
		t.Fatalf("NewWorkflowExecutorWithMetrics: %v", err)
	}
	exec.SetCheckpointManager(NewCheckpointManager(k8s, wr))
	wf := &ottoflowv1alpha1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Name: "wf", Namespace: "default"},
		Spec:       ottoflowv1alpha1.WorkflowSpec{Steps: []ottoflowv1alpha1.Step{step1, step2}},
	}
	if err := exec.ExecuteWorkflow(ctx, wf, wr); err != nil {
		t.Fatalf("ExecuteWorkflow: %v", err)
	}
	if captured == nil {
		t.Fatal("no checkpoint ConfigMap was written; every save was skipped")
	}

	// Resume: a new executor and a new cluster that holds only the captured checkpoint.
	restored := captured.DeepCopy()
	restored.ResourceVersion = ""
	wr2 := newRun(ottoflowv1alpha1.WorkflowRunPhaseRunning, 1)
	k8s2 := fake.NewClientBuilder().WithScheme(newTestScheme()).WithStatusSubresource(wr2).WithObjects(wr2, restored).Build()
	snap, err := NewCheckpointManager(k8s2, wr2).Load(ctx)
	if err != nil || snap == nil {
		t.Fatalf("Load: snapshot=%v err=%v", snap, err)
	}
	if snap.LastCompletedStep != "step2" {
		t.Errorf("LastCompletedStep = %q, want step2: the save after step 2 did not happen", snap.LastCompletedStep)
	}
	exec2, err := NewWorkflowExecutorWithMetrics(k8s2, nil, nil, nil, wr2, 0, 5, nil)
	if err != nil {
		t.Fatalf("NewWorkflowExecutorWithMetrics: %v", err)
	}
	exec2.SetCheckpointManager(NewCheckpointManager(k8s2, wr2))
	wf2 := &ottoflowv1alpha1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Name: "wf", Namespace: "default"},
		Spec:       ottoflowv1alpha1.WorkflowSpec{Steps: []ottoflowv1alpha1.Step{step1, step2, step3}},
	}
	if err := exec2.ExecuteWorkflow(ctx, wf2, wr2); err != nil {
		t.Fatalf("resumed ExecuteWorkflow: %v", err)
	}
	vars, _ := exec2.GetContextManager().ReadContext(ctx)
	v := vars["variables"].(map[string]interface{})
	if want := map[string]interface{}{"a": int64(1)}; !reflect.DeepEqual(v["o"], want) {
		t.Errorf("restored o = %T(%#v), want %#v", v["o"], v["o"], want)
	}
	if v["b"] != int64(2) || v["c"] != int64(3) {
		t.Errorf("b = %#v, c = %#v, want int64(2) and int64(3)", v["b"], v["c"])
	}
}
