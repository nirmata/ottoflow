/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package executor

import (
	"context"
	"strings"
	"testing"
	"time"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
	"github.com/nirmata/ottoflow/internal/agent"
	"github.com/nirmata/ottoflow/internal/workflow/token"
)

// An integer step output must stay an integer in the workflow context, so
// `variables.count + 1` works whichever path wrote the output. CEL has no
// `double + int` overload, so a float64 here fails the run.
func TestIntegerStepOutputsSupportIntMath(t *testing.T) {
	newExec := func(t *testing.T, wr *ottoflowv1alpha1.WorkflowRun) *WorkflowExecutor {
		t.Helper()
		k8s := fake.NewClientBuilder().WithScheme(newTestScheme()).WithStatusSubresource(wr).WithObjects(wr).Build()
		exec, err := NewWorkflowExecutor(k8s, wr)
		if err != nil {
			t.Fatalf("NewWorkflowExecutor: %v", err)
		}
		if err := exec.GetContextManager().InitializeContext(context.Background(), &ottoflowv1alpha1.Workflow{}, nil); err != nil {
			t.Fatalf("InitializeContext: %v", err)
		}
		return exec
	}
	writeOutputs := func(t *testing.T, exec *WorkflowExecutor, step ottoflowv1alpha1.Step) {
		t.Helper()
		ctx := context.Background()
		cm := exec.GetContextManager()
		out, err := exec.celEvaluator.EvaluateStepOutputs(ctx, step, exec.celEvaluator.BuildVariableMap(cm.GetContext()))
		if err != nil {
			t.Fatalf("EvaluateStepOutputs: %v", err)
		}
		if err := cm.WriteStepOutputs(ctx, step.Name, out); err != nil {
			t.Fatalf("WriteStepOutputs: %v", err)
		}
	}

	cases := map[string]func(t *testing.T) *WorkflowExecutor{
		"expression output (control)": func(t *testing.T) *WorkflowExecutor {
			exec := newExec(t, newTestWorkflowRun("int-expr"))
			writeOutputs(t, exec, ottoflowv1alpha1.Step{Name: "setCount", Outputs: []ottoflowv1alpha1.Output{{Name: "count", Expression: "41"}}})
			return exec
		},
		"value output": func(t *testing.T) *WorkflowExecutor {
			exec := newExec(t, newTestWorkflowRun("int-value"))
			writeOutputs(t, exec, ottoflowv1alpha1.Step{Name: "setCount", Outputs: []ottoflowv1alpha1.Output{{Name: "count", Value: &apiextensionsv1.JSON{Raw: []byte(`41`)}}}})
			return exec
		},
		"waitForCallback output": func(t *testing.T) *WorkflowExecutor {
			wr := newTestWorkflowRun("int-callback")
			wr.Status.PendingCallback = &ottoflowv1alpha1.CallbackState{
				TokenHash: token.HashToken("cb_" + strings.Repeat("a1b2c3d4", 8)),
				StepName:  "await",
				ExpiresAt: time.Now().Add(time.Hour).Unix(),
				Outputs:   apiextensionsv1.JSON{Raw: []byte(`{"count":41}`)},
			}
			exec := newExec(t, wr)
			step := ottoflowv1alpha1.Step{Name: "await", WaitForCallback: &ottoflowv1alpha1.WaitForCallbackStep{Timeout: "1h"}}
			if _, err := exec.executeWaitForCallback(context.Background(), wr, step); err != nil {
				t.Fatalf("executeWaitForCallback: %v", err)
			}
			return exec
		},
		"workflowRef output": func(t *testing.T) *WorkflowExecutor {
			wr := newTestWorkflowRun("int-ref")
			subWF := &ottoflowv1alpha1.Workflow{
				ObjectMeta: metav1.ObjectMeta{Name: "sub-wf", Namespace: "default"},
				Spec: ottoflowv1alpha1.WorkflowSpec{
					Steps: []ottoflowv1alpha1.Step{
						{Name: "subStep", Outputs: []ottoflowv1alpha1.Output{{Name: "n", Expression: "40 + 1"}}},
					},
					Outputs: []ottoflowv1alpha1.Output{{Name: "count", Expression: "variables.n"}},
				},
			}
			k8s := fake.NewClientBuilder().WithScheme(newTestScheme()).WithStatusSubresource(wr).WithObjects(wr, subWF).Build()
			exec, err := NewWorkflowExecutorWithAgentExecutor(k8s, nil, nil, nil, wr, agent.NewMockAgentExecutor(), false, 0, 5, nil)
			if err != nil {
				t.Fatalf("NewWorkflowExecutorWithAgentExecutor: %v", err)
			}
			if err := exec.GetContextManager().InitializeContext(context.Background(), &ottoflowv1alpha1.Workflow{}, nil); err != nil {
				t.Fatalf("InitializeContext: %v", err)
			}
			step := ottoflowv1alpha1.Step{Name: "callSub", WorkflowRef: &ottoflowv1alpha1.StepWorkflowRef{Name: "sub-wf"}}
			if _, err := exec.executeWorkflowReference(context.Background(), wr, step); err != nil {
				t.Fatalf("executeWorkflowReference: %v", err)
			}
			return exec
		},
	}

	for name, run := range cases {
		t.Run(name, func(t *testing.T) {
			exec := run(t)
			vars := exec.celEvaluator.BuildVariableMap(exec.GetContextManager().GetContext())
			got, err := exec.celEvaluator.EvaluateExpression(context.Background(), "variables.count + 1", vars)
			if err != nil {
				t.Fatalf("variables.count + 1: %v (variables.count is %T)", err, vars["variables"].(map[string]interface{})["count"])
			}
			if got != int64(42) {
				t.Errorf("variables.count + 1 = %T(%v), want int64(42)", got, got)
			}
		})
	}
}
