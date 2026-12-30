/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package auth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestServiceAccountFromContext(t *testing.T) {
	if sa, ok := ServiceAccountFromContext(context.Background()); ok {
		t.Fatalf("unauthenticated context returned %q", sa)
	}
	c, _ := captureTokenReview()
	var got string
	var ok bool
	next := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { got, ok = ServiceAccountFromContext(r.Context()) })
	r := bearerRequest()
	r.Header.Set("Impersonate-User", "system:serviceaccount:other:admin")
	NewTokenReviewAndSARAuthenticator(c, "ns", "").Middleware(next).ServeHTTP(httptest.NewRecorder(), r)
	if !ok || got != "system:serviceaccount:ns:sa" {
		t.Fatalf("ServiceAccountFromContext = %q, %v; want the TokenReview username", got, ok)
	}
}
