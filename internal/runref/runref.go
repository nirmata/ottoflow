/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

// Package runref carries, on a context, the WorkflowRun and step an agent call
// is made for, so code that sends model or tool requests can attribute them.
// It imports nothing, so any package can read it.
package runref

import "context"

// Ref names a WorkflowRun by UID and a step within it by name.
type Ref struct {
	RunUID string
	Step   string
}

type key struct{}

// With returns a context carrying r. A zero Ref clears any Ref ctx carried, for work that
// outlives the call, such as a long-lived stream shared by later runs.
func With(ctx context.Context, r Ref) context.Context {
	if _, ok := From(ctx); !ok && r == (Ref{}) {
		return ctx
	}
	return context.WithValue(ctx, key{}, r)
}

// From returns the Ref set on ctx by With; false when there is none or it was cleared.
func From(ctx context.Context) (Ref, bool) {
	r, _ := ctx.Value(key{}).(Ref)
	return r, r != (Ref{})
}
