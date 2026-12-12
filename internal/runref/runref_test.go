/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package runref

import (
	"context"
	"testing"
)

func TestWithAndFrom(t *testing.T) {
	if _, ok := From(context.Background()); ok {
		t.Error("From on a bare context reported a Ref")
	}
	if _, ok := From(With(context.Background(), Ref{})); ok {
		t.Error("a zero Ref was stored")
	}
	ctx := With(context.Background(), Ref{RunUID: "u1", Step: "a"})
	ctx = With(ctx, Ref{RunUID: "u1", Step: "b"})
	if r, ok := From(ctx); !ok || r != (Ref{RunUID: "u1", Step: "b"}) {
		t.Errorf("From = %+v, %v; want the latest Ref", r, ok)
	}
	if r, ok := From(With(ctx, Ref{})); ok || r != (Ref{}) {
		t.Errorf("a zero Ref did not clear: %+v, %v", r, ok)
	}
}
