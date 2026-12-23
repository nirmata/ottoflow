/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package auth

import "context"

// ServiceAccountFromContext returns the ServiceAccount username ("system:serviceaccount:<ns>:<name>")
// that Middleware authenticated for the request, if any.
func ServiceAccountFromContext(ctx context.Context) (string, bool) {
	c, ok := CallerFromContext(ctx)
	return c.User, ok && c.User != ""
}
