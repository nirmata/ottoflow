/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package controller

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
)

const crashLoopFilter = `object.status.containerStatuses.exists(c, has(c.state.waiting) && c.state.waiting.reason == "CrashLoopBackOff")`

type forEnv struct {
	t     *testing.T
	c     client.Client
	tm    *TriggerManager
	clk   *clocktesting.FakeClock
	wf    *ottoflowv1alpha1.Workflow
	spec  *ottoflowv1alpha1.EventTrigger
	ctx   context.Context
	podNS string
}

func newForEnv(t *testing.T, d time.Duration) *forEnv {
	t.Helper()
	wf := &ottoflowv1alpha1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Name: "wf", Namespace: "default", UID: "wf-uid"},
		Spec:       ottoflowv1alpha1.WorkflowSpec{Steps: []ottoflowv1alpha1.Step{{Name: "s1", Expressions: []ottoflowv1alpha1.Expression{{Name: "x", Expression: `"ok"`}}}}},
	}
	c := makeFakeClient(wf)
	tm := NewTriggerManager(c, unitTestScheme, nil)
	clk := clocktesting.NewFakeClock(time.Now())
	tm.clock = clk
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return &forEnv{
		t: t, c: c, tm: tm, clk: clk, wf: wf, ctx: ctx, podNS: "default",
		spec: &ottoflowv1alpha1.EventTrigger{
			Resources:    []ottoflowv1alpha1.EventResource{{APIVersion: "v1", Kind: "Pod", Namespace: "default"}},
			CELFilter:    crashLoopFilter,
			For:          &metav1.Duration{Duration: d},
			InputMapping: map[string]string{"restarts": "object.status.containerStatuses[0].restartCount"},
		},
	}
}

// pendingCount reports how many objects of the test trigger have a running `for` clock.
func (e *forEnv) pendingCount() int {
	e.tm.pendingMu.Lock()
	defer e.tm.pendingMu.Unlock()
	return len(e.tm.pendingState["trig"])
}

// pod builds a Pod in the given waiting state (empty reason = running).
func pod(reason string, restarts int32) *corev1.Pod {
	cs := corev1.ContainerStatus{Name: "app", RestartCount: restarts}
	if reason != "" {
		cs.State.Waiting = &corev1.ContainerStateWaiting{Reason: reason}
	} else {
		cs.State.Running = &corev1.ContainerStateRunning{}
	}
	return &corev1.Pod{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "default", UID: types.UID("p1-uid")},
		Status:     corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{cs}},
	}
}

// store writes p to the fake API server (what firePending re-reads).
func (e *forEnv) store(p *corev1.Pod) {
	e.t.Helper()
	cur := &corev1.Pod{}
	if err := e.c.Get(e.ctx, client.ObjectKeyFromObject(p), cur); err == nil {
		// Replace rather than Update: the fake client drops status on a plain Update. The
		// UID is set explicitly, so the object keeps its identity.
		if err := e.c.Delete(e.ctx, cur); err != nil {
			e.t.Fatal(err)
		}
	}
	if err := e.c.Create(e.ctx, p.DeepCopy()); err != nil {
		e.t.Fatal(err)
	}
}

// event stores p and delivers it as a watch event.
func (e *forEnv) event(p *corev1.Pod, typ watch.EventType) {
	e.t.Helper()
	if typ != watch.Deleted {
		e.store(p)
	}
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(p)
	if err != nil {
		e.t.Fatal(err)
	}
	u := &unstructured.Unstructured{Object: m}
	u.SetAPIVersion("v1")
	u.SetKind("Pod")
	if err := e.tm.CreateWorkflowRunFromEvent(e.ctx, "trig", e.wf, e.spec, u, typ); err != nil {
		e.t.Fatal(err)
	}
}

func (e *forEnv) runs() []ottoflowv1alpha1.WorkflowRun {
	e.t.Helper()
	var l ottoflowv1alpha1.WorkflowRunList
	if err := e.c.List(e.ctx, &l); err != nil {
		e.t.Fatal(err)
	}
	return l.Items
}

// waitRuns waits for the AfterFunc goroutine to produce n runs (and no more).
func (e *forEnv) waitRuns(n int) []ottoflowv1alpha1.WorkflowRun {
	e.t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		r := e.runs()
		if len(r) == n && e.pendingCount() == 0 || len(r) > n {
			if len(r) != n {
				e.t.Fatalf("runs = %d, want %d", len(r), n)
			}
			return r
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("runs = %d, want %d (pending=%d)", len(r), n, e.pendingCount())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// assertNoRuns lets any due callback run, then checks nothing was created.
func (e *forEnv) assertNoRuns() {
	e.t.Helper()
	time.Sleep(50 * time.Millisecond)
	if r := e.runs(); len(r) != 0 {
		e.t.Fatalf("runs = %d, want 0", len(r))
	}
}

func TestEventTriggerFor_FiresOnlyAfterDuration(t *testing.T) {
	e := newForEnv(t, 5*time.Minute)
	e.event(pod("CrashLoopBackOff", 2), watch.Modified)
	if n := e.pendingCount(); n != 1 {
		t.Fatalf("pending = %d, want 1", n)
	}
	e.clk.Step(4*time.Minute + 59*time.Second)
	e.assertNoRuns()

	e.clk.Step(time.Second)
	runs := e.waitRuns(1)
	if got := runs[0].Status.Trigger; got == nil || got.EventResource == nil || got.EventResource.Name != "p1" {
		t.Fatalf("trigger info = %+v", got)
	}
}

// Mutant: armPending resets the clock on every matching event.
func TestEventTriggerFor_RepeatMatchesDoNotResetClock(t *testing.T) {
	e := newForEnv(t, 5*time.Minute)
	e.event(pod("CrashLoopBackOff", 2), watch.Modified)
	e.clk.Step(3 * time.Minute)
	e.event(pod("CrashLoopBackOff", 3), watch.Modified)
	e.clk.Step(2 * time.Minute)
	runs := e.waitRuns(1)
	// inputMapping is evaluated on the object re-read at fire time.
	if got := runs[0].Spec.InputValues["restarts"]; got != "3" {
		t.Fatalf("restarts input = %q, want 3", got)
	}
}

// Mutant: a non-matching event leaves the pending clock running.
func TestEventTriggerFor_NonMatchingEventCancels(t *testing.T) {
	e := newForEnv(t, 5*time.Minute)
	e.event(pod("CrashLoopBackOff", 2), watch.Modified)
	e.clk.Step(3 * time.Minute)
	e.event(pod("", 3), watch.Modified) // recovered
	if n := e.pendingCount(); n != 0 {
		t.Fatalf("pending = %d, want 0", n)
	}
	e.clk.Step(10 * time.Minute)
	e.assertNoRuns()

	// Crash-looping again starts a fresh clock.
	e.event(pod("CrashLoopBackOff", 4), watch.Modified)
	e.clk.Step(5 * time.Minute)
	e.waitRuns(1)
}

// Mutant: DELETE is subject to the operations filter (here UPDATE-only) and never cancels.
func TestEventTriggerFor_DeleteCancels(t *testing.T) {
	e := newForEnv(t, 5*time.Minute)
	e.spec.Operations = []string{"UPDATE"}
	e.event(pod("CrashLoopBackOff", 2), watch.Modified)
	e.event(pod("CrashLoopBackOff", 2), watch.Deleted)
	if n := e.pendingCount(); n != 0 {
		t.Fatalf("pending = %d, want 0", n)
	}
	e.clk.Step(5 * time.Minute)
	e.assertNoRuns()
}

// The watch missed the deletion: the re-read at fire time must catch it.
func TestEventTriggerFor_ObjectGoneAtFireTime(t *testing.T) {
	e := newForEnv(t, 5*time.Minute)
	p := pod("CrashLoopBackOff", 2)
	e.event(p, watch.Modified)
	if err := e.c.Delete(e.ctx, p); err != nil {
		t.Fatal(err)
	}
	e.clk.Step(5 * time.Minute)
	e.assertNoRuns()
}

// The watch missed a recovery: the re-read must re-check celFilter.
func TestEventTriggerFor_ConditionClearedAtFireTime(t *testing.T) {
	e := newForEnv(t, 5*time.Minute)
	e.event(pod("CrashLoopBackOff", 2), watch.Modified)
	e.store(pod("", 3))
	e.clk.Step(5 * time.Minute)
	e.assertNoRuns()
}

func TestEventTriggerFor_UnregisterStopsClocks(t *testing.T) {
	e := newForEnv(t, 5*time.Minute)
	e.event(pod("CrashLoopBackOff", 2), watch.Modified)
	e.tm.unregisterEventTrigger("trig")
	e.clk.Step(5 * time.Minute)
	e.assertNoRuns()
}

// Reconcile re-registers on every Workflow event; an unchanged trigger must keep its clocks,
// a changed one must drop them.
func TestEventTriggerFor_ReRegisterKeepsClocksUnlessSpecChanged(t *testing.T) {
	e := newForEnv(t, 5*time.Minute)
	e.tm.watcherFactory = &fakeWatcherFactory{}
	if err := e.tm.registerEventTrigger(e.ctx, "trig", e.wf, e.spec); err != nil {
		t.Fatal(err)
	}
	e.event(pod("CrashLoopBackOff", 2), watch.Modified)

	same := e.spec.DeepCopy()
	if err := e.tm.registerEventTrigger(e.ctx, "trig", e.wf, same); err != nil {
		t.Fatal(err)
	}
	if n := e.pendingCount(); n != 1 {
		t.Fatalf("pending after identical re-register = %d, want 1", n)
	}

	changed := e.spec.DeepCopy()
	changed.For = &metav1.Duration{Duration: 10 * time.Minute}
	if err := e.tm.registerEventTrigger(e.ctx, "trig", e.wf, changed); err != nil {
		t.Fatal(err)
	}
	if n := e.pendingCount(); n != 0 {
		t.Fatalf("pending after changed re-register = %d, want 0", n)
	}
	e.tm.unregisterEventTrigger("trig")
}

// Without `for`, behaviour is unchanged: the first matching event creates the run.
func TestEventTriggerFor_AbsentFiresImmediately(t *testing.T) {
	e := newForEnv(t, 0)
	e.spec.For = nil
	e.event(pod("CrashLoopBackOff", 2), watch.Modified)
	if r := e.runs(); len(r) != 1 {
		t.Fatalf("runs = %d, want 1", len(r))
	}
}
