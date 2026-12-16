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

	"sigs.k8s.io/controller-runtime/pkg/client/fake"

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
