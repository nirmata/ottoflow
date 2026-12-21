/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
	"github.com/nirmata/ottoflow/internal/agent"
	workflowexecutor "github.com/nirmata/ottoflow/internal/workflow/executor"
)

// ctxAwareClient mimics the real client: a done ctx fails the call before it reaches the server
// (client-go: "client rate limiter Wait returned an error: context canceled").
func ctxAwareClient(objs ...client.Object) (client.WithWatch, *int) {
	updates := 0
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(&ottoflowv1alpha1.WorkflowRun{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, k client.ObjectKey, o client.Object,
				opts ...client.GetOption) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				return c.Get(ctx, k, o, opts...)
			},
			SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, o client.Object,
				opts ...client.SubResourceUpdateOption) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				updates++
				return c.SubResource(sub).Update(ctx, o, opts...)
			},
		}).Build()
	return c, &updates
}

func newRun() *ottoflowv1alpha1.WorkflowRun {
	return &ottoflowv1alpha1.WorkflowRun{
		ObjectMeta: metav1.ObjectMeta{Name: "r", Namespace: "default"},
		Spec: ottoflowv1alpha1.WorkflowRunSpec{
			WorkflowRef: ottoflowv1alpha1.WorkflowRef{Name: "wf"},
			Execution: &ottoflowv1alpha1.WorkflowRunExecutionSpec{
				Checkpointing: &ottoflowv1alpha1.CheckpointingConfig{Enabled: true},
			},
		},
	}
}

// The interrupted status, once persisted and retried without a checkpoint, must run to completion.
func TestInterruptedStatusRetriesWithoutCheckpoint(t *testing.T) {
	for _, tc := range []struct {
		shape   string
		rewrite bool
	}{{"execFail", false}, {"execFail", true}, {"matchCondFail", true}} {
		rewrite := tc.rewrite
		run := newRun()
		wf := &ottoflowv1alpha1.Workflow{
			ObjectMeta: metav1.ObjectMeta{Name: "wf", Namespace: "default"},
			Spec: ottoflowv1alpha1.WorkflowSpec{Steps: []ottoflowv1alpha1.Step{
				{Name: "step1", Expressions: []ottoflowv1alpha1.Expression{{Name: "a", Expression: "1 + 2"}}},
				{Name: "step2", DependsOn: []string{"step1"},
					Expressions: []ottoflowv1alpha1.Expression{{Name: "b", Expression: "3"}}},
			}},
		}
		c, updates := ctxAwareClient(run, wf)

		// Status as the executor leaves it after root-ctx cancel mid-step1 (the execution-failure path).
		signalAt := metav1.NewTime(time.Now())
		done := metav1.NewTime(signalAt.Add(10 * time.Millisecond))
		run.Status.Phase = ottoflowv1alpha1.WorkflowRunPhaseFailed
		run.Status.AuditSnapshotError = "context canceled"
		run.Status.Message = "Step step1 failed: context canceled" // recordWorkflowFailure
		step1 := ottoflowv1alpha1.StepStatus{
			Phase: ottoflowv1alpha1.StepPhaseFailed, Error: "context canceled", Message: "context canceled",
			StartTime: &signalAt, CompletionTime: &done,
		}
		if tc.shape == "matchCondFail" {
			step1 = ottoflowv1alpha1.StepStatus{
				Phase: ottoflowv1alpha1.StepPhaseFailed, Error: "matchCondition evaluation failed: context canceled",
			}
		}
		run.Status.StepStatuses = map[string]ottoflowv1alpha1.StepStatus{
			"step1": step1, "step2": {Phase: ottoflowv1alpha1.StepPhasePending},
		}
		if rewrite {
			markInterrupted(&run.Status)
		}
		writeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := persistWorkflowRunStatus(writeCtx, c, client.ObjectKeyFromObject(run),
			run.Status, preserveDeadlineFailure); err != nil {
			t.Fatal(err)
		}
		cancel()

		// Assert what the server holds, not the helper's return value.
		stored := &ottoflowv1alpha1.WorkflowRun{}
		_ = c.Get(context.Background(), client.ObjectKeyFromObject(run), stored)
		t.Logf("%s rewrite=%v stored: updates=%d phase=%s runMsg=%q step1=%s msg=%q auditErr=%q", tc.shape,
			rewrite, *updates, stored.Status.Phase, stored.Status.Message, stored.Status.StepStatuses["step1"].Phase,
			stored.Status.StepStatuses["step1"].Message, stored.Status.AuditSnapshotError)
		if rewrite && (stored.Status.Message != interruptedMessage ||
			stored.Status.StepStatuses["step1"].Message != "interrupted by SIGTERM (was Failed)") {
			t.Errorf("marker not stored")
		}

		// The controller's retryTransientFailure: Phase=Pending, Attempts+1, StepStatuses untouched.
		stored.Status.Phase = ottoflowv1alpha1.WorkflowRunPhasePending
		stored.Status.Execution = &ottoflowv1alpha1.WorkflowRunExecutionStatus{Attempts: 1}

		exec, err := workflowexecutor.NewWorkflowExecutorWithAgentExecutor(
			c, nil, nil, nil, stored, agent.NewMockAgentExecutor(), false, 0, 5, nil)
		if err != nil {
			t.Fatal(err)
		}
		exec.SetCheckpointManager(workflowexecutor.NewCheckpointManager(c, stored)) // no checkpoint CM exists
		err = exec.ExecuteWorkflow(context.Background(), wf, stored)
		t.Logf("%s rewrite=%v retry: err=%v phase=%s step1=%s step2=%s", tc.shape, rewrite, err,
			stored.Status.Phase, stored.Status.StepStatuses["step1"].Phase, stored.Status.StepStatuses["step2"].Phase)
		if rewrite && stored.Status.Phase != ottoflowv1alpha1.WorkflowRunPhaseSucceeded {
			t.Errorf("retry after interrupted write did not complete: phase=%s", stored.Status.Phase)
		}
		if rewrite && stored.Status.AuditSnapshotError != "" {
			t.Errorf("AuditSnapshotError not cleared")
		}
		if !rewrite && stored.Status.Phase == ottoflowv1alpha1.WorkflowRunPhaseSucceeded {
			t.Errorf("control: expected the un-rewritten status to wedge, but it succeeded")
		}
	}
}

// Every non-Pending step goes back to Pending, whatever its phase or FailurePolicy: a retry
// without a checkpoint restore must not skip a step whose outputs it no longer has.
func TestMarkInterruptedResetsEveryNonPendingStep(t *testing.T) {
	st := ottoflowv1alpha1.WorkflowRunStatus{
		Phase: ottoflowv1alpha1.WorkflowRunPhaseFailed,
		StepStatuses: map[string]ottoflowv1alpha1.StepStatus{
			"done":    {Phase: ottoflowv1alpha1.StepPhaseSucceeded},
			"skipped": {Phase: ottoflowv1alpha1.StepPhaseSkipped},
			"soft":    {Phase: ottoflowv1alpha1.StepPhaseFailed, Error: "boom"},
			// matchCondition failure: Failed, Error only, no StartTime/CompletionTime.
			"gate":    {Phase: ottoflowv1alpha1.StepPhaseFailed, Error: "matchCondition evaluation failed: context canceled"},
			"running": {Phase: ottoflowv1alpha1.StepPhaseRunning},
			"waiting": {Phase: ottoflowv1alpha1.StepPhasePending, Message: "keep"},
		},
	}
	markInterrupted(&st)
	wantMsg := map[string]string{
		"done":    "interrupted by SIGTERM (was Succeeded)",
		"skipped": "interrupted by SIGTERM (was Skipped)",
		"soft":    "interrupted by SIGTERM (was Failed)",
		"gate":    "interrupted by SIGTERM (was Failed)",
		"running": "interrupted by SIGTERM (was Running)",
		"waiting": "keep",
	}
	for name, s := range st.StepStatuses {
		want := wantMsg[name]
		if s.Phase != ottoflowv1alpha1.StepPhasePending || s.Message != want || s.Error != "" {
			t.Errorf("step %s not reset: %+v", name, s)
		}
	}
	if st.Phase != ottoflowv1alpha1.WorkflowRunPhaseRunning {
		t.Errorf("run phase=%s, want Running", st.Phase)
	}
}

// apiserverStub serves GET and PUT /status for one WorkflowRun and counts the updates it stores.
type apiserverStub struct {
	mu      sync.Mutex
	run     ottoflowv1alpha1.WorkflowRun
	updates int
}

func (a *apiserverStub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if r.Method == http.MethodPut {
		var in ottoflowv1alpha1.WorkflowRun
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		a.run.Status = in.Status
		a.updates++
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(&a.run)
}

func realClientFor(t *testing.T, srv *httptest.Server) client.Client {
	t.Helper()
	gvk := ottoflowv1alpha1.GroupVersion.WithKind("WorkflowRun")
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{ottoflowv1alpha1.GroupVersion})
	mapper.Add(gvk, meta.RESTScopeNamespace)
	c, err := client.New(&rest.Config{Host: srv.URL}, client.Options{Scheme: scheme, Mapper: mapper})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// With the real client, a write on a cancelled ctx never reaches the server and must say so
// (client-go's RetryOnConflict alone returns nil). persistBounded must still land after the signal.
func TestPersistAfterSignalReachesServer(t *testing.T) {
	stub := &apiserverStub{run: ottoflowv1alpha1.WorkflowRun{
		TypeMeta:   metav1.TypeMeta{APIVersion: ottoflowv1alpha1.GroupVersion.String(), Kind: "WorkflowRun"},
		ObjectMeta: metav1.ObjectMeta{Name: "r", Namespace: "default", ResourceVersion: "1"},
	}}
	srv := httptest.NewServer(stub)
	defer srv.Close()
	c := realClientFor(t, srv)
	key := client.ObjectKey{Name: "r", Namespace: "default"}
	status := ottoflowv1alpha1.WorkflowRunStatus{
		Phase: ottoflowv1alpha1.WorkflowRunPhaseRunning, Message: interruptedMessage,
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := persistWorkflowRunStatus(ctx, c, key, status, preserveTerminalStatus); err == nil {
		t.Fatalf("persist on a cancelled ctx returned nil, server updates=%d", stub.updates)
	}
	if stub.updates != 0 {
		t.Fatalf("cancelled ctx reached the server: updates=%d", stub.updates)
	}

	if err := persistBounded(ctx, c, key, status, preserveTerminalStatus); err != nil {
		t.Fatalf("persistBounded after cancel: %v", err)
	}
	stub.mu.Lock()
	defer stub.mu.Unlock()
	if stub.updates != 1 || stub.run.Status.Message != interruptedMessage {
		t.Fatalf("server did not store the update: updates=%d status=%+v", stub.updates, stub.run.Status)
	}
}

// A SIGTERM during startup must not write Failed (it would block a checkpoint retry).
func TestUpdateExecutionFailureSkippedWhenInterrupted(t *testing.T) {
	run := newRun()
	c, updates := ctxAwareClient(run)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	updateExecutionFailure(ctx, c, client.ObjectKeyFromObject(run), run, "j", "p", "boom")
	if *updates != 0 || run.Status.Phase == ottoflowv1alpha1.WorkflowRunPhaseFailed {
		t.Fatalf("startup failure recorded under a done ctx: updates=%d phase=%s", *updates, run.Status.Phase)
	}
	updateExecutionFailure(context.Background(), c, client.ObjectKeyFromObject(run), run, "j", "p", "boom")
	if *updates != 1 {
		t.Fatalf("live ctx must still record the failure: updates=%d", *updates)
	}
}

// End to end through runWorkflowToCompletion: a SIGTERM mid-forEach must exit non-zero and leave the
// stored run Running with the in-flight step Pending and marked, so a controller retry re-runs it.
func TestRunWorkflowToCompletionInterrupted(t *testing.T) {
	run := newRun()
	wf := &ottoflowv1alpha1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Name: "wf", Namespace: "default"},
		Spec: ottoflowv1alpha1.WorkflowSpec{Steps: []ottoflowv1alpha1.Step{
			{Name: "loop", ForEach: &ottoflowv1alpha1.StepForEach{
				Items: `["a", "b", "c"]`, MaxConcurrency: 1,
				Step: &ottoflowv1alpha1.StepForEachStep{
					Outputs: []ottoflowv1alpha1.Output{{Name: "r", Expression: `variables.item`}},
				},
			}},
			{Name: "after", DependsOn: []string{"loop"},
				Expressions: []ottoflowv1alpha1.Expression{{Name: "x", Expression: "1"}}},
		}},
	}
	c, _ := ctxAwareClient(run, wf)
	exec, err := workflowexecutor.NewWorkflowExecutorWithAgentExecutor(
		c, nil, nil, nil, run, agent.NewMockAgentExecutor(), false, 0, 5, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm := workflowexecutor.NewCheckpointManager(c, run)
	exec.SetCheckpointManager(cm)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	exec.SetProgressCallback(func(r *ottoflowv1alpha1.WorkflowRun, _ *ottoflowv1alpha1.Workflow) {
		if r.Status.StepStatuses["loop"].Message == "1/3 items" {
			cancel() // SIGTERM arrives after the first item
		}
	})
	cfg := runnerConfig{
		runName: "r", runNamespace: "default", runKey: client.ObjectKeyFromObject(run), jobName: "j", podName: "p",
	}

	if code := runWorkflowToCompletion(ctx, exec, cm, wf, run, c, cfg); code != exitInterrupted {
		t.Fatalf("exit code=%d, want %d", code, exitInterrupted)
	}
	stored := &ottoflowv1alpha1.WorkflowRun{}
	if err := c.Get(context.Background(), cfg.runKey, stored); err != nil {
		t.Fatal(err)
	}
	loop := stored.Status.StepStatuses["loop"]
	t.Logf("stored: phase=%s msg=%q loop=%s loopMsg=%q",
		stored.Status.Phase, stored.Status.Message, loop.Phase, loop.Message)
	if stored.Status.Phase != ottoflowv1alpha1.WorkflowRunPhaseRunning || stored.Status.Message != interruptedMessage ||
		loop.Phase != ottoflowv1alpha1.StepPhasePending || loop.Message != "interrupted by SIGTERM (was Failed)" {
		t.Fatalf("interrupted status not stored: %+v", stored.Status)
	}
}

// A Continue step that fails after SIGTERM must be stored Pending (was Failed), not final.
func TestRunWorkflowToCompletionInterruptedContinueStep(t *testing.T) {
	run := newRun()
	wf := &ottoflowv1alpha1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Name: "wf", Namespace: "default"},
		Spec: ottoflowv1alpha1.WorkflowSpec{Steps: []ottoflowv1alpha1.Step{
			{Name: "s", FailurePolicy: ottoflowv1alpha1.FailurePolicyContinue,
				Expressions: []ottoflowv1alpha1.Expression{{Name: "x", Expression: "variables.doesNotExist"}}},
		}},
	}
	c, _ := ctxAwareClient(run, wf)
	exec := retryExecutor(t, c, run)
	cm := workflowexecutor.NewCheckpointManager(c, run)
	exec.SetCheckpointManager(cm)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	exec.SetProgressCallback(func(r *ottoflowv1alpha1.WorkflowRun, _ *ottoflowv1alpha1.Workflow) {
		if r.Status.StepStatuses["s"].Phase == ottoflowv1alpha1.StepPhaseRunning {
			cancel() // SIGTERM arrives while the step runs
		}
	})
	cfg := runnerConfig{runName: "r", runNamespace: "default", runKey: client.ObjectKeyFromObject(run)}

	if code := runWorkflowToCompletion(ctx, exec, cm, wf, run, c, cfg); code != exitInterrupted {
		t.Fatalf("exit code=%d, want %d", code, exitInterrupted)
	}
	stored := &ottoflowv1alpha1.WorkflowRun{}
	if err := c.Get(context.Background(), cfg.runKey, stored); err != nil {
		t.Fatal(err)
	}
	if s := stored.Status.StepStatuses["s"]; stored.Status.Phase != ottoflowv1alpha1.WorkflowRunPhaseRunning ||
		s.Phase != ottoflowv1alpha1.StepPhasePending || s.Message != "interrupted by SIGTERM (was Failed)" {
		t.Fatalf("Continue step stored as final: %+v", stored.Status)
	}
}

// The signal arriving after the run completed (err == nil, ctx done) is a success: exit 0, the
// success write, and no interrupted rewrite.
func TestRunWorkflowToCompletionSignalAfterCompletionIsSuccess(t *testing.T) {
	run := newRun()
	wf := &ottoflowv1alpha1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Name: "wf", Namespace: "default"},
		Spec: ottoflowv1alpha1.WorkflowSpec{Steps: []ottoflowv1alpha1.Step{
			{Name: "only", Expressions: []ottoflowv1alpha1.Expression{{Name: "x", Expression: "1"}}},
		}},
	}
	c, _ := ctxAwareClient(run, wf)
	exec, err := workflowexecutor.NewWorkflowExecutorWithAgentExecutor(
		c, nil, nil, nil, run, agent.NewMockAgentExecutor(), false, 0, 5, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm := workflowexecutor.NewCheckpointManager(c, run)
	exec.SetCheckpointManager(cm)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	exec.SetProgressCallback(func(r *ottoflowv1alpha1.WorkflowRun, _ *ottoflowv1alpha1.Workflow) {
		if r.Status.StepStatuses["only"].Phase == ottoflowv1alpha1.StepPhaseSucceeded {
			cancel() // SIGTERM lands after the last step succeeded
		}
	})
	cfg := runnerConfig{
		runName: "r", runNamespace: "default", runKey: client.ObjectKeyFromObject(run), jobName: "j", podName: "p",
	}

	code := runWorkflowToCompletion(ctx, exec, cm, wf, run, c, cfg)
	if ctx.Err() == nil {
		t.Fatal("test did not cancel the ctx after the run completed")
	}
	stored := &ottoflowv1alpha1.WorkflowRun{}
	if err := c.Get(context.Background(), cfg.runKey, stored); err != nil {
		t.Fatal(err)
	}
	t.Logf("code=%d stored: phase=%s msg=%q only=%s exec=%+v", code, stored.Status.Phase, stored.Status.Message,
		stored.Status.StepStatuses["only"].Phase, stored.Status.Execution)
	if code != 0 {
		t.Fatalf("exit code=%d, want 0", code)
	}
	if stored.Status.Phase != ottoflowv1alpha1.WorkflowRunPhaseSucceeded ||
		stored.Status.Message == interruptedMessage ||
		stored.Status.StepStatuses["only"].Phase != ottoflowv1alpha1.StepPhaseSucceeded ||
		stored.Status.Execution == nil ||
		stored.Status.Execution.Phase != string(ottoflowv1alpha1.WorkflowRunPhaseSucceeded) {
		t.Fatalf("success path not taken: %+v", stored.Status)
	}
}

// A run interrupted and then resumed to success must not keep the interrupt marker at run level.
func TestResumedRunSuccessClearsInterruptedMessage(t *testing.T) {
	run := newRun()
	run.Status.Phase = ottoflowv1alpha1.WorkflowRunPhaseRunning
	run.Status.Message = interruptedMessage
	run.Status.Execution = &ottoflowv1alpha1.WorkflowRunExecutionStatus{Message: interruptedMessage}
	wf := &ottoflowv1alpha1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Name: "wf", Namespace: "default"},
		Spec: ottoflowv1alpha1.WorkflowSpec{Steps: []ottoflowv1alpha1.Step{
			{Name: "only", Expressions: []ottoflowv1alpha1.Expression{{Name: "x", Expression: "1"}}},
		}},
	}
	c, _ := ctxAwareClient(run, wf)
	exec, err := workflowexecutor.NewWorkflowExecutorWithAgentExecutor(
		c, nil, nil, nil, run, agent.NewMockAgentExecutor(), false, 0, 5, nil)
	if err != nil {
		t.Fatal(err)
	}
	cm := workflowexecutor.NewCheckpointManager(c, run)
	exec.SetCheckpointManager(cm)
	cfg := runnerConfig{
		runName: "r", runNamespace: "default", runKey: client.ObjectKeyFromObject(run), jobName: "j", podName: "p",
	}

	if code := runWorkflowToCompletion(context.Background(), exec, cm, wf, run, c, cfg); code != 0 {
		t.Fatalf("exit code=%d, want 0", code)
	}
	stored := &ottoflowv1alpha1.WorkflowRun{}
	if err := c.Get(context.Background(), cfg.runKey, stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != ottoflowv1alpha1.WorkflowRunPhaseSucceeded ||
		stored.Status.Message == interruptedMessage ||
		stored.Status.Execution == nil || stored.Status.Execution.Message == interruptedMessage {
		t.Fatalf("interrupt marker survived success: %+v exec=%+v", stored.Status, stored.Status.Execution)
	}
}

// The worst case from signal to exit must stay inside the runner pod's grace period with margin.
func TestShutdownBudgetFitsGracePeriod(t *testing.T) {
	const grace, margin = workflowexecutor.RunnerTerminationGracePeriod, 8 * time.Second
	// The hard stop waits persistTimeout for a final write that starts just before it fires.
	if worst := defaultHardStop + persistTimeout + hardStopFlushTimeout; worst > grace-margin {
		t.Fatalf("worst case %s leaves under %s of the %s grace period", worst, margin, grace)
	}
	// Normal interrupted path: shared flush+write budget plus the OTel flush deferred in run().
	if normal := persistTimeout + otelFlushTimeout; normal > defaultHardStop {
		t.Fatalf("normal interrupted path %s outlasts the hard stop %s", normal, defaultHardStop)
	}
	if persistTimeout-jobCheckTimeout < 3*time.Second {
		t.Fatalf("Job check leaves the success write under 3s of %s", persistTimeout)
	}
}

// A checkpoint save that hangs must not use up the budget of the interrupted-status write: the
// status reaches the server even though Flush times out.
func TestInterruptedStatusSurvivesStalledCheckpointSave(t *testing.T) {
	run := newRun()
	wf := &ottoflowv1alpha1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Name: "wf", Namespace: "default"},
		Spec:       ottoflowv1alpha1.WorkflowSpec{Steps: []ottoflowv1alpha1.Step{{Name: "loop"}}},
	}
	c, _ := ctxAwareClient(run, wf)
	release := make(chan struct{})
	defer close(release)
	stalled := interceptor.NewClient(c, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, k client.ObjectKey, o client.Object,
			opts ...client.GetOption) error {
			if _, ok := o.(*corev1.ConfigMap); ok {
				select {
				case <-release:
				case <-ctx.Done():
				}
				return ctx.Err()
			}
			return c.Get(ctx, k, o, opts...)
		},
	})
	cm := workflowexecutor.NewCheckpointManager(stalled, run)
	cm.SaveAsync(context.Background(), workflowexecutor.CheckpointSnapshot{Version: 1})
	run.Status.StepStatuses = map[string]ottoflowv1alpha1.StepStatus{
		"loop": {Phase: ottoflowv1alpha1.StepPhaseRunning},
	}
	cfg := runnerConfig{runName: "r", runNamespace: "default", runKey: client.ObjectKeyFromObject(run)}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	persistInterrupted(ctx, cm, c, cfg, wf, run, context.Canceled)

	stored := &ottoflowv1alpha1.WorkflowRun{}
	if err := c.Get(context.Background(), cfg.runKey, stored); err != nil {
		t.Fatal(err)
	}
	if got := stored.Status.StepStatuses["loop"]; got.Phase != ottoflowv1alpha1.StepPhasePending ||
		got.Message != "interrupted by SIGTERM (was Running)" {
		t.Fatalf("interrupted status not stored behind a stalled checkpoint save: %+v", stored.Status)
	}
}

func TestReplacementPodRecoversFromStartupFailure(t *testing.T) {
	for _, interrupted := range []bool{false, true} {
		name := "success"
		if interrupted {
			name = "interrupted"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			run := newRun()
			run.Status.Phase = ottoflowv1alpha1.WorkflowRunPhaseRunning
			backoff := int32(1)
			run.Spec.Execution.Job = &ottoflowv1alpha1.WorkflowRunJobSpec{BackoffLimit: &backoff}
			run.Spec.Execution.Checkpointing.Enabled = false
			wf := &ottoflowv1alpha1.Workflow{
				ObjectMeta: metav1.ObjectMeta{Name: "wf", Namespace: "default"},
				Spec: ottoflowv1alpha1.WorkflowSpec{Steps: []ottoflowv1alpha1.Step{
					{Name: "step", ForEach: &ottoflowv1alpha1.StepForEach{
						Items: `["a", "b", "c"]`, MaxConcurrency: 1,
						Step: &ottoflowv1alpha1.StepForEachStep{Outputs: []ottoflowv1alpha1.Output{
							{Name: "value", Expression: `variables.item`},
						}},
					}},
				}},
			}
			c, _ := ctxAwareClient(run, wf)
			key := client.ObjectKeyFromObject(run)
			updateExecutionFailure(ctx, c, key, run, "job", "pod-1", "transient startup failure")
			replacement := mustLoadWorkflowRun(ctx, c, key)
			if replacement.Status.Phase != ottoflowv1alpha1.WorkflowRunPhaseRunning ||
				replacement.Status.Execution.Phase != string(ottoflowv1alpha1.WorkflowRunPhaseFailed) {
				t.Fatalf("startup execution failure not stored independently: %+v", replacement.Status)
			}
			mustPersistRunningStatus(ctx, c, key, replacement, "job", "pod-2")
			started := mustLoadWorkflowRun(ctx, c, key)
			if started.Status.Execution.JobName != "job" || started.Status.Execution.PodName != "pod-2" {
				t.Fatalf("replacement startup not stored: %+v", started.Status.Execution)
			}
			exec := retryExecutor(t, c, replacement)
			cm := workflowexecutor.NewCheckpointManager(c, replacement)
			exec.SetCheckpointManager(cm)
			if interrupted {
				exec.SetProgressCallback(func(r *ottoflowv1alpha1.WorkflowRun, _ *ottoflowv1alpha1.Workflow) {
					if r.Status.StepStatuses["step"].Message == "1/3 items" {
						cancel()
					}
				})
			}
			cfg := runnerConfig{runName: key.Name, runNamespace: key.Namespace, runKey: key, jobName: "job", podName: "pod-2"}
			code := runWorkflowToCompletion(ctx, exec, cm, wf, replacement, c, cfg)
			stored := mustLoadWorkflowRun(context.Background(), c, key)
			if interrupted {
				if ctx.Err() == nil || code != exitInterrupted || stored.Status.Phase != ottoflowv1alpha1.WorkflowRunPhaseRunning ||
					stored.Status.Message != interruptedMessage ||
					stored.Status.StepStatuses["step"].Phase != ottoflowv1alpha1.StepPhasePending {
					t.Fatalf("replacement interruption not stored: code=%d status=%+v", code, stored.Status)
				}
			} else if code != 0 || stored.Status.Phase != ottoflowv1alpha1.WorkflowRunPhaseSucceeded ||
				stored.Status.Execution.PodName != "pod-2" {
				t.Fatalf("successful replacement not stored: code=%d phase=%s execution=%+v",
					code, stored.Status.Phase, stored.Status.Execution)
			}
		})
	}
}

func TestGuardedStatusWritesPreserveTerminalRunAfterConflict(t *testing.T) {
	for _, policy := range []statusWritePolicy{preserveTerminalStatus, mergeStartupFailure} {
		t.Run(fmt.Sprint(policy), func(t *testing.T) {
			run := newRun()
			c, updates := ctxAwareClient(run)
			key := client.ObjectKeyFromObject(run)
			attempts := 0
			racing := interceptor.NewClient(c, interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object,
					opts ...client.SubResourceUpdateOption) error {
					attempts++
					if attempts == 1 {
						latest := mustLoadWorkflowRun(ctx, c, key)
						latest.Status.Phase = ottoflowv1alpha1.WorkflowRunPhaseFailed
						latest.Status.Message = "controller terminal verdict"
						if err := c.Status().Update(ctx, latest); err != nil {
							return err
						}
						return apierrors.NewConflict(schema.GroupResource{Resource: "workflowruns"}, run.Name, context.Canceled)
					}
					return c.SubResource(sub).Update(ctx, obj, opts...)
				},
			})
			status := ottoflowv1alpha1.WorkflowRunStatus{
				Phase: ottoflowv1alpha1.WorkflowRunPhaseRunning, Message: interruptedMessage,
				Execution: &ottoflowv1alpha1.WorkflowRunExecutionStatus{Phase: "Failed", Message: "startup failure"},
			}
			if err := persistWorkflowRunStatus(context.Background(), racing, key, status, policy); err != nil {
				t.Fatal(err)
			}
			stored := mustLoadWorkflowRun(context.Background(), c, key)
			if attempts != 1 || *updates != 1 || stored.Status.Phase != ottoflowv1alpha1.WorkflowRunPhaseFailed ||
				stored.Status.Message != "controller terminal verdict" {
				t.Fatalf("terminal conflict retry overwritten: attempts=%d updates=%d status=%+v",
					attempts, *updates, stored.Status)
			}
		})
	}
}

func TestGuardedStatusWritesPreserveTerminalRun(t *testing.T) {
	for _, phase := range []ottoflowv1alpha1.WorkflowRunPhase{
		ottoflowv1alpha1.WorkflowRunPhaseFailed,
		ottoflowv1alpha1.WorkflowRunPhaseSucceeded,
	} {
		for _, writer := range []string{"interrupted", "startup"} {
			t.Run(string(phase)+"/"+writer, func(t *testing.T) {
				stored := newRun()
				completion := metav1.Now()
				stored.Status = ottoflowv1alpha1.WorkflowRunStatus{
					Phase: phase, Message: "controller terminal verdict", CompletionTime: &completion,
					Execution: &ottoflowv1alpha1.WorkflowRunExecutionStatus{LastTerminationReason: "DeadlineExceeded"},
					StepStatuses: map[string]ottoflowv1alpha1.StepStatus{
						"step": {Phase: ottoflowv1alpha1.StepPhaseFailed, Message: "original history"},
					},
				}
				c, updates := ctxAwareClient(stored)
				key := client.ObjectKeyFromObject(stored)
				before := mustLoadWorkflowRun(context.Background(), c, key)
				inMemory := newRun()
				inMemory.Status.Phase = ottoflowv1alpha1.WorkflowRunPhaseRunning
				inMemory.Status.StepStatuses = map[string]ottoflowv1alpha1.StepStatus{
					"step": {Phase: ottoflowv1alpha1.StepPhaseRunning},
				}
				if writer == "startup" {
					updateExecutionFailure(context.Background(), c, key, inMemory, "job", "pod", "startup failure")
				} else {
					ctx, cancel := context.WithCancel(context.Background())
					cancel()
					wf := &ottoflowv1alpha1.Workflow{ObjectMeta: metav1.ObjectMeta{Name: "wf"}}
					cfg := runnerConfig{runName: key.Name, runNamespace: key.Namespace, runKey: key}
					cm := workflowexecutor.NewCheckpointManager(c, inMemory)
					persistInterrupted(ctx, cm, c, cfg, wf, inMemory, context.Canceled)
				}
				after := mustLoadWorkflowRun(context.Background(), c, key)
				if *updates != 0 || !reflect.DeepEqual(after.Status, before.Status) {
					t.Fatalf("terminal status overwritten: updates=%d before=%+v after=%+v", *updates, before.Status, after.Status)
				}
			})
		}
	}
}

// A runner whose run moved on to a newer attempt must not overwrite it with its interrupted, failure
// or post-signal success write; a write at the same attempt still lands.
func TestGuardedStatusWritesFenceNewerAttempt(t *testing.T) {
	writers := map[string]func(c client.Client, key client.ObjectKey, run *ottoflowv1alpha1.WorkflowRun){
		"interrupted": func(c client.Client, key client.ObjectKey, run *ottoflowv1alpha1.WorkflowRun) {
			wf := &ottoflowv1alpha1.Workflow{ObjectMeta: metav1.ObjectMeta{Name: "wf"}}
			cfg := runnerConfig{runName: key.Name, runNamespace: key.Namespace, runKey: key}
			persistInterrupted(context.Background(), workflowexecutor.NewCheckpointManager(c, run), c, cfg, wf, run,
				context.Canceled)
		},
		"failure": func(c client.Client, key client.ObjectKey, run *ottoflowv1alpha1.WorkflowRun) {
			persistExecutionFailure(context.Background(), c, key, run, "job", "pod", "boom")
		},
		"startup-failure": func(c client.Client, key client.ObjectKey, run *ottoflowv1alpha1.WorkflowRun) {
			updateExecutionFailure(context.Background(), c, key, run, "job", "pod", "startup failure")
		},
		// After the signal the success write uses preserveTerminalStatus; no Job object, so the Job check fails open.
		"success-after-signal": func(c client.Client, key client.ObjectKey, run *ottoflowv1alpha1.WorkflowRun) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			run.Status.Phase = ottoflowv1alpha1.WorkflowRunPhaseSucceeded
			persistExecutionSuccess(ctx, c, key, run, "job", "pod")
		},
	}
	storedAt := func(phase ottoflowv1alpha1.WorkflowRunPhase, attempts int32) *ottoflowv1alpha1.WorkflowRun {
		stored := newRun()
		stored.Status = ottoflowv1alpha1.WorkflowRunStatus{
			Phase: phase, Message: "newer attempt",
			Execution: &ottoflowv1alpha1.WorkflowRunExecutionStatus{Attempts: attempts},
		}
		return stored
	}
	runnerAt := func(attempts int32) *ottoflowv1alpha1.WorkflowRun {
		run := newRun()
		run.Status.Phase = ottoflowv1alpha1.WorkflowRunPhaseRunning
		run.Status.Execution = &ottoflowv1alpha1.WorkflowRunExecutionStatus{Attempts: attempts}
		return run
	}
	for name, write := range writers {
		for sub, phase := range map[string]ottoflowv1alpha1.WorkflowRunPhase{
			"succeeded-newer": ottoflowv1alpha1.WorkflowRunPhaseSucceeded,
			"running-newer":   ottoflowv1alpha1.WorkflowRunPhaseRunning,
		} {
			t.Run(name+"/"+sub, func(t *testing.T) {
				stored := storedAt(phase, 1)
				c, updates := ctxAwareClient(stored)
				key := client.ObjectKeyFromObject(stored)
				before := mustLoadWorkflowRun(context.Background(), c, key)
				write(c, key, runnerAt(0))
				after := mustLoadWorkflowRun(context.Background(), c, key)
				if *updates != 0 || !reflect.DeepEqual(after.Status, before.Status) {
					t.Fatalf("newer attempt overwritten: updates=%d before=%+v after=%+v",
						*updates, before.Status, after.Status)
				}
			})
		}
		t.Run(name+"/newer-after-conflict", func(t *testing.T) {
			stored := storedAt(ottoflowv1alpha1.WorkflowRunPhaseRunning, 0)
			c, updates := ctxAwareClient(stored)
			key := client.ObjectKeyFromObject(stored)
			calls := 0
			racing := interceptor.NewClient(c, interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object,
					opts ...client.SubResourceUpdateOption) error {
					calls++
					if calls == 1 {
						latest := mustLoadWorkflowRun(ctx, c, key)
						latest.Status.Phase = ottoflowv1alpha1.WorkflowRunPhasePending
						latest.Status.Execution = &ottoflowv1alpha1.WorkflowRunExecutionStatus{Attempts: 1}
						if err := c.Status().Update(ctx, latest); err != nil {
							return err
						}
						return apierrors.NewConflict(schema.GroupResource{Resource: "workflowruns"}, key.Name, context.Canceled)
					}
					return c.SubResource(sub).Update(ctx, obj, opts...)
				},
			})
			write(racing, key, runnerAt(0))
			after := mustLoadWorkflowRun(context.Background(), c, key)
			if calls != 1 || *updates != 1 || after.Status.Phase != ottoflowv1alpha1.WorkflowRunPhasePending ||
				after.Status.Execution.Attempts != 1 {
				t.Fatalf("newer attempt overwritten after conflict: calls=%d updates=%d status=%+v",
					calls, *updates, after.Status)
			}
		})
		t.Run(name+"/same-attempt-lands", func(t *testing.T) {
			stored := storedAt(ottoflowv1alpha1.WorkflowRunPhaseRunning, 1)
			c, updates := ctxAwareClient(stored)
			key := client.ObjectKeyFromObject(stored)
			before := mustLoadWorkflowRun(context.Background(), c, key)
			write(c, key, runnerAt(1))
			after := mustLoadWorkflowRun(context.Background(), c, key)
			// The startup-failure write replaces only Execution, so compare the whole status.
			if *updates != 1 || reflect.DeepEqual(after.Status, before.Status) {
				t.Fatalf("same-attempt write dropped: updates=%d status=%+v", *updates, after.Status)
			}
		})
	}
}

// The success write keeps the controller's terminal verdict: a deadline Failed, and a non-deadline
// Failed it stored before deleting the Job (a stuck pod; no Job object, so the Job check reads
// NotFound and fails open).
func TestSuccessPreservesControllerVerdict(t *testing.T) {
	completion := metav1.Now()
	deadline := ottoflowv1alpha1.WorkflowRunStatus{
		Phase: ottoflowv1alpha1.WorkflowRunPhaseFailed, Message: "controller deadline verdict",
		CompletionTime: &completion,
		Execution: &ottoflowv1alpha1.WorkflowRunExecutionStatus{
			Phase: "Failed", LastTerminationReason: "DeadlineExceeded", Attempts: 2,
		},
	}
	for _, tc := range []struct {
		name    string
		verdict ottoflowv1alpha1.WorkflowRunStatus
		// beforeSignal keeps ctx live, so the first success write runs under preserveDeadlineFailure.
		beforeSignal bool
	}{
		{name: "deadline", verdict: deadline},
		{name: "stuck-pod", verdict: ottoflowv1alpha1.WorkflowRunStatus{
			Phase: ottoflowv1alpha1.WorkflowRunPhaseFailed, Message: "controller stuck-pod verdict",
			FailureReason: ottoflowv1alpha1.WorkflowRunFailureReasonRunnerRefUnresolved, CompletionTime: &completion,
			Execution: &ottoflowv1alpha1.WorkflowRunExecutionStatus{Phase: "Failed", CompletionTime: &completion},
		}},
		{name: "deadline-before-signal", verdict: deadline, beforeSignal: true},
	} {
		for _, conflict := range []bool{false, true} {
			t.Run(tc.name+"/"+fmt.Sprint(conflict), func(t *testing.T) {
				run := newRun()
				run.Status = tc.verdict
				base, updates := ctxAwareClient(run)
				key := client.ObjectKeyFromObject(run)
				expected := mustLoadWorkflowRun(context.Background(), base, key)
				if conflict {
					active := expected.DeepCopy()
					active.Status = ottoflowv1alpha1.WorkflowRunStatus{Phase: ottoflowv1alpha1.WorkflowRunPhaseRunning}
					if err := base.Status().Update(context.Background(), active); err != nil {
						t.Fatal(err)
					}
					*updates = 0
				}
				attempts := 0
				racing := interceptor.NewClient(base, interceptor.Funcs{
					SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object,
						opts ...client.SubResourceUpdateOption) error {
						attempts++
						if conflict && attempts == 1 {
							latest := mustLoadWorkflowRun(ctx, c, key)
							latest.Status = expected.Status
							if err := c.Status().Update(ctx, latest); err != nil {
								return err
							}
							return apierrors.NewConflict(schema.GroupResource{Resource: "workflowruns"}, run.Name, context.Canceled)
						}
						return c.SubResource(sub).Update(ctx, obj, opts...)
					},
				})
				inMemory := newRun()
				inMemory.Status.Phase = ottoflowv1alpha1.WorkflowRunPhaseSucceeded
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				if !tc.beforeSignal {
					cancel()
				}
				persistExecutionSuccess(ctx, racing, key, inMemory, "job", "pod")
				stored := mustLoadWorkflowRun(context.Background(), base, key)
				wantUpdates := 0
				if conflict {
					wantUpdates = 1
				}
				if attempts != wantUpdates || *updates != wantUpdates || !reflect.DeepEqual(stored.Status, expected.Status) {
					t.Fatalf("controller verdict overwritten: attempts=%d updates=%d got=%+v want=%+v",
						attempts, *updates, stored.Status, expected.Status)
				}
			})
		}
	}
}

func TestStartupFailureMergesLatestExecutionOnly(t *testing.T) {
	for _, conflict := range []bool{false, true} {
		t.Run(fmt.Sprint(conflict), func(t *testing.T) {
			run := newRun()
			run.Status = ottoflowv1alpha1.WorkflowRunStatus{
				Phase: ottoflowv1alpha1.WorkflowRunPhaseRunning, Message: "controller state",
				StepStatuses: map[string]ottoflowv1alpha1.StepStatus{"step": {Phase: ottoflowv1alpha1.StepPhasePending}},
				Execution:    &ottoflowv1alpha1.WorkflowRunExecutionStatus{Attempts: 3, LastTerminationReason: "Error"},
			}
			base, _ := ctxAwareClient(run)
			key := client.ObjectKeyFromObject(run)
			expected := mustLoadWorkflowRun(context.Background(), base, key)
			var c client.Client = base
			if conflict {
				attempts := 0
				c = interceptor.NewClient(base, interceptor.Funcs{
					SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object,
						opts ...client.SubResourceUpdateOption) error {
						attempts++
						if attempts == 1 {
							latest := mustLoadWorkflowRun(ctx, c, key)
							// Same attempt: a raised Attempts means a newer attempt, whose status the
							// write must leave alone (TestGuardedStatusWritesFenceNewerAttempt).
							latest.Status.Message = "newer controller state"
							latest.Status.Execution.LastTerminationReason = "Evicted"
							if err := c.Status().Update(ctx, latest); err != nil {
								return err
							}
							expected = mustLoadWorkflowRun(ctx, c, key)
							return apierrors.NewConflict(schema.GroupResource{Resource: "workflowruns"}, run.Name, context.Canceled)
						}
						return c.SubResource(sub).Update(ctx, obj, opts...)
					},
				})
			}
			updateExecutionFailure(context.Background(), c, key, run.DeepCopy(), "job", "pod", "startup failure")
			stored := mustLoadWorkflowRun(context.Background(), base, key)
			execution := stored.Status.Execution
			if execution == nil || execution.Phase != "Failed" || execution.Message != "startup failure" ||
				execution.JobName != "job" || execution.PodName != "pod" || execution.CompletionTime == nil ||
				execution.Attempts != expected.Status.Execution.Attempts ||
				execution.LastTerminationReason != expected.Status.Execution.LastTerminationReason {
				t.Fatalf("startup diagnostics or retry bookkeeping lost: %+v", execution)
			}
			stored.Status.Execution = expected.Status.Execution
			if !reflect.DeepEqual(stored.Status, expected.Status) {
				t.Fatalf("run-level state overwritten: got=%+v want=%+v", stored.Status, expected.Status)
			}
		})
	}
}

// runCapturingExit runs f on its own goroutine and returns the code it exits with, through
// klog.FlushAndExit or by returning.
func runCapturingExit(t *testing.T, f func() int) int {
	t.Helper()
	codes := make(chan int, 1)
	prev := klog.OsExit
	klog.OsExit = func(code int) {
		codes <- code
		runtime.Goexit() // OsExit must not return to its caller
	}
	defer func() { klog.OsExit = prev }()
	go func() { codes <- f() }()
	select {
	case code := <-codes:
		return code
	case <-time.After(30 * time.Second):
		t.Fatal("run did not exit")
		return 0
	}
}

// A step that fails for a real reason and only then sees the signal must be stored Failed with exit 1,
// not rewritten as interrupted: the controller does not retry a Failed run.
func TestRunWorkflowToCompletionFailureBeforeSignalStaysFailed(t *testing.T) {
	missingKey := []ottoflowv1alpha1.Expression{{Name: "x", Expression: "variables.doesNotExist"}}
	for name, step := range map[string]ottoflowv1alpha1.Step{
		"step": {Name: "boom", Expressions: missingKey},
		"matchCondition": {Name: "boom", Expressions: []ottoflowv1alpha1.Expression{{Name: "x", Expression: "1"}},
			MatchConditions: []ottoflowv1alpha1.MatchCondition{{Name: "m", Expression: "variables.doesNotExist"}}},
	} {
		t.Run(name, func(t *testing.T) {
			run := newRun()
			wf := &ottoflowv1alpha1.Workflow{
				ObjectMeta: metav1.ObjectMeta{Name: "wf", Namespace: "default"},
				Spec:       ottoflowv1alpha1.WorkflowSpec{Steps: []ottoflowv1alpha1.Step{step}},
			}
			c, _ := ctxAwareClient(run, wf)
			exec, err := workflowexecutor.NewWorkflowExecutorWithAgentExecutor(
				c, nil, nil, nil, run, agent.NewMockAgentExecutor(), false, 0, 5, nil)
			if err != nil {
				t.Fatal(err)
			}
			cm := workflowexecutor.NewCheckpointManager(c, run)
			exec.SetCheckpointManager(cm)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			exec.SetProgressCallback(func(r *ottoflowv1alpha1.WorkflowRun, _ *ottoflowv1alpha1.Workflow) {
				if r.Status.StepStatuses["boom"].Phase == ottoflowv1alpha1.StepPhaseFailed {
					cancel() // SIGTERM lands after the step has already failed
				}
			})
			cfg := runnerConfig{
				runName: "r", runNamespace: "default", runKey: client.ObjectKeyFromObject(run), jobName: "j", podName: "p",
			}

			code := runCapturingExit(t, func() int { return runWorkflowToCompletion(ctx, exec, cm, wf, run, c, cfg) })
			stored := &ottoflowv1alpha1.WorkflowRun{}
			if err := c.Get(context.Background(), cfg.runKey, stored); err != nil {
				t.Fatal(err)
			}
			boom := stored.Status.StepStatuses["boom"]
			t.Logf("code=%d ctxErr=%v stored: phase=%s msg=%q boom=%s err=%q",
				code, ctx.Err(), stored.Status.Phase, stored.Status.Message, boom.Phase, boom.Error)
			if ctx.Err() == nil {
				t.Fatal("test did not cancel the ctx")
			}
			if code != 1 || stored.Status.Phase != ottoflowv1alpha1.WorkflowRunPhaseFailed ||
				boom.Phase != ottoflowv1alpha1.StepPhaseFailed || !strings.Contains(boom.Error, "doesNotExist") {
				t.Fatalf("real failure not kept: code=%d phase=%s boom=%+v", code, stored.Status.Phase, boom)
			}
		})
	}
}

// The controller's env value sets the hard-stop default; an unset, unparsable or non-positive value
// falls back to the compiled default.
func TestHardStopDefaultFromEnv(t *testing.T) {
	for in, want := range map[string]time.Duration{
		"":      workflowexecutor.RunnerShutdownHardStop,
		"20s":   20 * time.Second,
		"bogus": workflowexecutor.RunnerShutdownHardStop,
		"0s":    workflowexecutor.RunnerShutdownHardStop,
		"-5s":   workflowexecutor.RunnerShutdownHardStop,
	} {
		if got := hardStopDefault(in); got != want {
			t.Errorf("hardStopDefault(%q) = %s, want %s", in, got, want)
		}
	}
}

// Once the final status write has started, the hard stop gives it its whole budget, even past the hard
// stop's own deadline. Without a write it still fires at its deadline. It exits 143, as the normal
// interrupted path does.
func TestHardStopWaitsForFinalWrite(t *testing.T) {
	const budget = time.Second
	for _, tc := range []struct {
		name     string
		d        time.Duration
		noticeAt time.Duration // after the signal; negative: before it; zero: never
		min, max time.Duration
	}{
		{name: "write started before the signal", d: 200 * time.Millisecond, noticeAt: -1,
			min: budget, max: budget + time.Second},
		{name: "write started after the signal", d: 500 * time.Millisecond, noticeAt: 100 * time.Millisecond,
			min: 100*time.Millisecond + budget, max: 100*time.Millisecond + budget + time.Second},
		{name: "no write", d: 200 * time.Millisecond, min: 200 * time.Millisecond, max: budget - 100*time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			writeStarted := make(chan struct{})
			if tc.noticeAt < 0 {
				close(writeStarted)
			}
			start := time.Now()
			cancel()
			if tc.noticeAt > 0 {
				timer := time.AfterFunc(tc.noticeAt, func() { close(writeStarted) })
				defer timer.Stop()
			}
			code := runCapturingExit(t, func() int {
				hardStopAfterSignal(ctx, tc.d, writeStarted, budget)
				return -1 // hardStopAfterSignal must not return
			})
			elapsed := time.Since(start)
			t.Logf("code=%d exited after %s (want %s..%s)", code, elapsed, tc.min, tc.max)
			if code != exitInterrupted || elapsed < tc.min || elapsed > tc.max {
				t.Fatalf("hard stop exited after %s with code %d, want between %s and %s", elapsed, code, tc.min, tc.max)
			}
		})
	}
}

// When the hard stop's timer and an already-started final write are both ready at once, the write
// still gets its budget. A 1ns hard stop makes both ready when the select runs.
func TestHardStopWaitsForFinalWriteWhenTimerAlsoReady(t *testing.T) {
	const budget = 50 * time.Millisecond
	writeStarted := make(chan struct{})
	close(writeStarted)
	for i := 0; i < 20; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		start := time.Now()
		code := runCapturingExit(t, func() int {
			hardStopAfterSignal(ctx, time.Nanosecond, writeStarted, budget)
			return -1
		})
		if elapsed := time.Since(start); code != exitInterrupted || elapsed < budget {
			t.Fatalf("run %d: hard stop exited after %s with code %d, want at least %s", i, elapsed, code, budget)
		}
	}
}

// A step re-run from the API status (checkpointing on, but no snapshot saved before the signal) must
// not keep the interrupt note from the earlier attempt once it runs again.
func TestRerunStepClearsInterruptedMessage(t *testing.T) {
	for name, step := range map[string]ottoflowv1alpha1.Step{
		"succeeds": {Name: "step1", Expressions: []ottoflowv1alpha1.Expression{{Name: "a", Expression: "1"}}},
		"matchCondition fails": {Name: "step1", Expressions: []ottoflowv1alpha1.Expression{{Name: "a", Expression: "1"}},
			MatchConditions: []ottoflowv1alpha1.MatchCondition{{Name: "m", Expression: "variables.doesNotExist"}}},
	} {
		t.Run(name, func(t *testing.T) {
			run := newRun()
			run.Status.Phase = ottoflowv1alpha1.WorkflowRunPhaseRunning
			run.Status.StepStatuses = map[string]ottoflowv1alpha1.StepStatus{
				"step1": {Phase: ottoflowv1alpha1.StepPhaseRunning}, // the signal landed during the first step
			}
			markInterrupted(&run.Status)
			wf := &ottoflowv1alpha1.Workflow{
				ObjectMeta: metav1.ObjectMeta{Name: "wf", Namespace: "default"},
				Spec:       ottoflowv1alpha1.WorkflowSpec{Steps: []ottoflowv1alpha1.Step{step}},
			}
			c, _ := ctxAwareClient(run, wf)
			exec, err := workflowexecutor.NewWorkflowExecutorWithAgentExecutor(
				c, nil, nil, nil, run, agent.NewMockAgentExecutor(), false, 0, 5, nil)
			if err != nil {
				t.Fatal(err)
			}
			exec.SetCheckpointManager(workflowexecutor.NewCheckpointManager(c, run)) // no snapshot exists
			err = exec.ExecuteWorkflow(context.Background(), wf, run)
			got := run.Status.StepStatuses["step1"]
			t.Logf("err=%v runPhase=%s step1=%s msg=%q error=%q", err, run.Status.Phase, got.Phase, got.Message, got.Error)
			if got.Phase == ottoflowv1alpha1.StepPhasePending || strings.HasPrefix(got.Message, interruptedMessage) {
				t.Fatalf("re-run step kept the interrupt note: %+v", got)
			}
		})
	}
}

func deadlineCond(t batchv1.JobConditionType) batchv1.JobCondition {
	return batchv1.JobCondition{Type: t, Status: corev1.ConditionTrue, Reason: batchv1.JobReasonDeadlineExceeded}
}

func deadlineJob(started time.Time, conds ...batchv1.JobCondition) *batchv1.Job {
	start, deadline := metav1.NewTime(started), int64(60)
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "job", Namespace: "default"},
		Spec:       batchv1.JobSpec{ActiveDeadlineSeconds: &deadline},
		Status:     batchv1.JobStatus{StartTime: &start, Conditions: conds},
	}
}

// After SIGTERM the runner writes success unless its Job already carries a DeadlineExceeded condition.
func TestSuccessAfterSignalChecksJobDeadline(t *testing.T) {
	past := time.Now().Add(-time.Hour)
	for _, tc := range []struct {
		name        string
		job         *batchv1.Job
		getJob      func(ctx context.Context, n int, job *batchv1.Job) error
		wantUpdates int
		fast        bool
		noSignal    bool
		// signalDuringRunGet delivers the signal while the status write reads the WorkflowRun.
		signalDuringRunGet bool
	}{
		{name: "FailureTarget observed", job: deadlineJob(past, deadlineCond(batchv1.JobFailureTarget))},
		{name: "Failed observed", job: deadlineJob(past, deadlineCond(batchv1.JobFailed))},
		{name: "condition seen on second GET", job: deadlineJob(past),
			getJob: func(_ context.Context, n int, job *batchv1.Job) error {
				if n == 2 {
					job.Status.Conditions = []batchv1.JobCondition{deadlineCond(batchv1.JobFailureTarget)}
				}
				return nil
			}},
		{name: "clock past, no condition", job: deadlineJob(past), wantUpdates: 1},
		{name: "Forbidden", job: deadlineJob(past, deadlineCond(batchv1.JobFailureTarget)), wantUpdates: 1, fast: true,
			getJob: func(context.Context, int, *batchv1.Job) error {
				return apierrors.NewForbidden(schema.GroupResource{Resource: "jobs"}, "job", fmt.Errorf("denied"))
			}},
		{name: "NotFound", wantUpdates: 1, fast: true},
		{name: "hung GET", job: deadlineJob(past, deadlineCond(batchv1.JobFailureTarget)), wantUpdates: 1,
			getJob: func(ctx context.Context, _ int, _ *batchv1.Job) error { <-ctx.Done(); return ctx.Err() }},
		{name: "deadline in the future", job: deadlineJob(time.Now()), wantUpdates: 1, fast: true},
		{name: "no signal", job: deadlineJob(past, deadlineCond(batchv1.JobFailureTarget)), wantUpdates: 1, fast: true,
			noSignal: true},
		{name: "signal during the WorkflowRun read", job: deadlineJob(past, deadlineCond(batchv1.JobFailureTarget)),
			fast: true, signalDuringRunGet: true},
		{name: "signal during the WorkflowRun read, deadline not due", job: deadlineJob(time.Now()),
			wantUpdates: 1, fast: true, signalDuringRunGet: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := newRun()
			run.Status.Phase = ottoflowv1alpha1.WorkflowRunPhaseRunning
			objs := []client.Object{run}
			if tc.job != nil {
				objs = append(objs, tc.job)
			}
			base, updates := ctxAwareClient(objs...)
			jobGets := 0
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			c := interceptor.NewClient(base, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, k client.ObjectKey, o client.Object,
					opts ...client.GetOption) error {
					if _, ok := o.(*ottoflowv1alpha1.WorkflowRun); ok && tc.signalDuringRunGet {
						cancel()
					}
					err := c.Get(ctx, k, o, opts...)
					if job, ok := o.(*batchv1.Job); ok {
						jobGets++
						if err == nil && tc.getJob != nil {
							err = tc.getJob(ctx, jobGets, job)
						}
					}
					return err
				},
			})
			key := client.ObjectKeyFromObject(run)
			inMemory := newRun()
			inMemory.Status.Phase = ottoflowv1alpha1.WorkflowRunPhaseSucceeded
			if !tc.noSignal && !tc.signalDuringRunGet {
				cancel()
			}
			start := time.Now()
			code := runCapturingExit(t, func() int {
				persistExecutionSuccess(ctx, c, key, inMemory, "job", "pod")
				return 0
			})
			stored := mustLoadWorkflowRun(context.Background(), base, key)
			wantPhase := ottoflowv1alpha1.WorkflowRunPhaseRunning
			if tc.wantUpdates > 0 {
				wantPhase = ottoflowv1alpha1.WorkflowRunPhaseSucceeded
			}
			if code != 0 || *updates != tc.wantUpdates || stored.Status.Phase != wantPhase {
				t.Fatalf("exit=%d updates=%d phase=%s; want exit=0 updates=%d phase=%s",
					code, *updates, stored.Status.Phase, tc.wantUpdates, wantPhase)
			}
			if tc.noSignal && jobGets != 0 {
				t.Fatalf("read the Job %d times without a signal; want 0", jobGets)
			}
			if elapsed := time.Since(start); tc.fast && elapsed > time.Second {
				t.Fatalf("waited %s for a Job that needs no wait", elapsed)
			}
		})
	}
}
