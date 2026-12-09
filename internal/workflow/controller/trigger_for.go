/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package controller

import (
	"context"
	"errors"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
	"github.com/nirmata/ottoflow/internal/logging"
	"github.com/nirmata/ottoflow/internal/metrics"
)

// EventTrigger.For: an object must keep matching celFilter for the whole duration before a
// WorkflowRun is created. The watch only delivers changes, so a timer per (trigger, object)
// fires the run once the duration has elapsed with no non-matching event in between.

// armPending starts the `for` clock for obj, or, if it is already running, records obj as the
// latest matching snapshot without resetting the clock.
func (tm *TriggerManager) armPending(ctx context.Context, triggerKey string, workflow *ottoflowv1alpha1.Workflow, eventSpec *ottoflowv1alpha1.EventTrigger, obj *unstructured.Unstructured) {
	key := eventObjectKey(obj)

	tm.pendingMu.Lock()
	defer tm.pendingMu.Unlock()
	byObj := tm.pendingState[triggerKey]
	if byObj == nil {
		byObj = make(map[string]*pendingEntry)
		tm.pendingState[triggerKey] = byObj
	}
	if e, ok := byObj[key]; ok {
		e.latest = obj.DeepCopy()
		return
	}
	e := &pendingEntry{latest: obj.DeepCopy()}
	byObj[key] = e
	// The callback takes pendingMu, which is held until this function returns, so it
	// cannot observe e before e.timer is set.
	e.timer = tm.clock.AfterFunc(eventSpec.For.Duration, func() {
		tm.firePending(ctx, triggerKey, key, e, workflow, eventSpec)
	})
	log.FromContext(ctx).V(1).Info("event trigger condition matched; waiting for `for` duration",
		logging.KeyWorkflow, workflow.Name, logging.KeyNamespace, workflow.Namespace,
		"object", client.ObjectKeyFromObject(obj), "for", eventSpec.For.Duration)
}

// firePending runs when e's `for` duration has elapsed. It re-reads the object so a deletion
// or change missed by the watch (e.g. across a 410 relist) cannot fire a stale run.
func (tm *TriggerManager) firePending(ctx context.Context, triggerKey, key string, e *pendingEntry, workflow *ottoflowv1alpha1.Workflow, eventSpec *ottoflowv1alpha1.EventTrigger) {
	tm.pendingMu.Lock()
	if cur, ok := tm.pendingState[triggerKey][key]; !ok || cur != e {
		tm.pendingMu.Unlock()
		return // cancelled or replaced after the timer was already due
	}
	delete(tm.pendingState[triggerKey], key)
	snapshot := e.latest
	tm.pendingMu.Unlock()

	if ctx.Err() != nil {
		return
	}
	logger := log.FromContext(ctx)

	obj := snapshot
	fresh := snapshot.DeepCopy()
	switch err := tm.client.Get(ctx, client.ObjectKeyFromObject(snapshot), fresh); {
	case apierrors.IsNotFound(err):
		return
	case err != nil:
		logger.V(1).Info("`for` re-read failed; using last matching snapshot", "err", err,
			logging.KeyWorkflow, workflow.Name, "object", client.ObjectKeyFromObject(snapshot))
	case fresh.GetUID() != snapshot.GetUID():
		return // deleted and recreated under the same name: a different object
	default:
		if !tm.celFilterMatches(ctx, workflow, eventSpec, fresh.Object) {
			return
		}
		obj = fresh
	}

	err := tm.createRunForMatchedObject(ctx, triggerKey, workflow, eventSpec, obj)
	logCreateErr(ctx, err, workflow, obj, watch.Modified)
}

// cancelPending stops the `for` clock for one object of a trigger, if one is running.
func (tm *TriggerManager) cancelPending(triggerKey, key string) {
	tm.pendingMu.Lock()
	defer tm.pendingMu.Unlock()
	if e, ok := tm.pendingState[triggerKey][key]; ok {
		e.timer.Stop()
		delete(tm.pendingState[triggerKey], key)
	}
}

// clearPending stops every `for` clock of a trigger.
func (tm *TriggerManager) clearPending(triggerKey string) {
	tm.pendingMu.Lock()
	defer tm.pendingMu.Unlock()
	for _, e := range tm.pendingState[triggerKey] {
		e.timer.Stop()
	}
	delete(tm.pendingState, triggerKey)
}

// logCreateErr logs a failed event-triggered create and counts it as dropped, except when the
// run was created and only its status write failed.
func logCreateErr(ctx context.Context, err error, workflow *ottoflowv1alpha1.Workflow, obj *unstructured.Unstructured, eventType watch.EventType) {
	if err == nil {
		return
	}
	msg := "WorkflowRun created but its status update failed"
	if !errors.Is(err, errStatusUpdateAfterCreate) {
		msg = "failed to create WorkflowRun from event"
		metrics.WorkflowTriggerEventsDroppedTotal.WithLabelValues(workflow.Name, workflow.Namespace, dropReasonAPIError).Inc()
	}
	log.FromContext(ctx).Error(err, msg, logging.KeyWorkflow, workflow.Name, logging.KeyNamespace, workflow.Namespace, "event", eventType, "object", client.ObjectKeyFromObject(obj))
}
