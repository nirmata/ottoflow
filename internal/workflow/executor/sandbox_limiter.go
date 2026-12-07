/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package executor

import (
	"context"
	"sync"

	"github.com/nirmata/ottoflow/internal/metrics"
)

// namespaceLimiter caps concurrent sandboxes per namespace.
type namespaceLimiter struct {
	max   int
	mu    sync.Mutex
	slots map[string]chan struct{}
}

func newNamespaceLimiter(max int) *namespaceLimiter {
	return &namespaceLimiter{max: max, slots: map[string]chan struct{}{}}
}

// acquire waits for a slot in namespace until ctx ends, and returns the function that frees it.
func (l *namespaceLimiter) acquire(ctx context.Context, namespace string) (func(), error) {
	l.mu.Lock()
	ch, ok := l.slots[namespace]
	if !ok {
		ch = make(chan struct{}, l.max)
		l.slots[namespace] = ch
	}
	l.mu.Unlock()

	release := func() { <-ch }
	select {
	case ch <- struct{}{}:
		return release, nil
	default:
	}
	waiting := metrics.SandboxCallsWaiting.WithLabelValues(namespace)
	waiting.Inc()
	defer waiting.Dec()
	select {
	case ch <- struct{}{}:
		return release, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
