/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	authorizationv1 "k8s.io/api/authorization/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
	"github.com/nirmata/ottoflow/internal/agent"
	"github.com/nirmata/ottoflow/internal/agent/sandbox"
	"github.com/nirmata/ottoflow/internal/auth"
	"github.com/nirmata/ottoflow/internal/metrics"
)

// Run headers the runner sends with each exec call. The gateway only logs them.
const (
	HeaderWorkflowRunNamespace = "X-OttoFlow-WorkflowRun-Namespace"
	HeaderWorkflowRunName      = "X-OttoFlow-WorkflowRun-Name"
	HeaderStep                 = "X-OttoFlow-Step"
)

// sandboxCleanupTimeout bounds cleanup, which runs on a fresh context so a cancelled call
// still deletes its sandbox.
const sandboxCleanupTimeout = 2 * time.Minute

// Dispatch stages, used in error messages and the failures metric.
const (
	stageDisabled    = "disabled"
	stageAuthorize   = "authorize"
	stageWorkspace   = "workspace"
	stageConcurrency = "concurrency"
	stageResolve     = "resolve"
	stagePrepare     = "prepare"
	stageCreate      = "create"
	stageRun         = "run"
	stageCleanup     = "cleanup"
)

// SubjectAccessReviewer creates SubjectAccessReviews; the typed client-go client satisfies it.
type SubjectAccessReviewer interface {
	Create(ctx context.Context, sar *authorizationv1.SubjectAccessReview, opts metav1.CreateOptions) (*authorizationv1.SubjectAccessReview, error)
}

// Versioner reads the sandbox backend's version.
type Versioner interface {
	Version(ctx context.Context) (string, error)
}

// SandboxDispatcher runs Agents with executionMode sandbox through a sandbox.Backend.
type SandboxDispatcher struct {
	k8sClient  client.Client
	sar        SubjectAccessReviewer
	backend    sandbox.Backend
	versioner  Versioner
	namespaces *SandboxNamespaces
	limiter    *namespaceLimiter
	llmAPIKey  func(provider string) (string, error)
	now        func() time.Time
	timing     maintenanceTiming

	// enabled is false until a version check finds a supported backend version.
	enabled atomic.Bool
	// mu guards disabledReason.
	mu             sync.Mutex
	disabledReason string
}

// NewSandboxDispatcher returns a dispatcher that is off until CheckVersion finds a supported
// backend version.
func NewSandboxDispatcher(
	k8sClient client.Client,
	sar SubjectAccessReviewer,
	backend sandbox.Backend,
	versioner Versioner,
	namespaces *SandboxNamespaces,
	maxConcurrentPerNamespace int,
) *SandboxDispatcher {
	d := &SandboxDispatcher{
		k8sClient:      k8sClient,
		sar:            sar,
		backend:        backend,
		versioner:      versioner,
		namespaces:     namespaces,
		limiter:        newNamespaceLimiter(maxConcurrentPerNamespace),
		llmAPIKey:      agent.ResolveLLMAPIKey,
		now:            time.Now,
		timing:         defaultMaintenanceTiming,
		disabledReason: "the sandbox backend version has not been checked yet",
	}
	return d
}

// dispatchError is a failed stage, reported in the ExecErrorResponse and the failures metric.
type dispatchError struct {
	stage string
	code  int
	err   error
}

func (e *dispatchError) Error() string { return fmt.Sprintf("sandbox %s: %v", e.stage, e.err) }

func fail(stage string, code int, err error) *dispatchError {
	return &dispatchError{stage: stage, code: code, err: err}
}

// serve runs one exec call in a new sandbox. It never re-sends the request once the backend
// has it and never falls back to service mode.
func (d *SandboxDispatcher) serve(w http.ResponseWriter, r *http.Request, agentCRD *ottoflowv1alpha1.Agent, req ExecRequest, llmEnv map[string]string) {
	ns := agentCRD.Namespace
	log := klog.FromContext(r.Context()).WithValues(
		"agent", agentCRD.Name, "namespace", ns,
		"workflowRunNamespace", r.Header.Get(HeaderWorkflowRunNamespace),
		"workflowRun", r.Header.Get(HeaderWorkflowRunName),
		"step", r.Header.Get(HeaderStep))
	var sandboxName string
	resp, err := d.dispatch(r, agentCRD, req, llmEnv, func(name string) {
		sandboxName = name
		log = log.WithValues("sandbox", name)
	})
	if err != nil {
		var de *dispatchError
		if !errors.As(err, &de) {
			de = fail(stageRun, http.StatusInternalServerError, err)
		}
		metrics.SandboxFailuresTotal.WithLabelValues(ns, de.stage).Inc()
		log.Info("Sandbox dispatch failed", "stage", de.stage, "error", de.err)
		msg := de.Error()
		if sandboxName != "" {
			msg = fmt.Sprintf("sandbox %s %s: %v", sandboxName, de.stage, de.err)
		}
		writeExecError(w, msg, de.code)
		return
	}
	log.V(2).Info("Sandbox dispatch finished", "status", resp.StatusCode)
	if resp.ContentType != "" {
		w.Header().Set("Content-Type", resp.ContentType)
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(resp.Body)
}

func (d *SandboxDispatcher) dispatch(
	r *http.Request,
	agentCRD *ottoflowv1alpha1.Agent,
	req ExecRequest,
	llmEnv map[string]string,
	named func(string),
) (*sandbox.RunResponse, error) {
	ctx := r.Context()
	ns := agentCRD.Namespace
	if !d.enabled.Load() {
		d.mu.Lock()
		reason := d.disabledReason
		d.mu.Unlock()
		return nil, fail(stageDisabled, http.StatusServiceUnavailable, errors.New(reason))
	}
	if err := d.authorize(ctx, agentCRD); err != nil {
		return nil, err
	}
	workspace, err := d.namespaces.Workspace(ns)
	if err != nil {
		return nil, fail(stageWorkspace, http.StatusForbidden, err)
	}
	release, err := d.limiter.acquire(ctx, ns)
	if err != nil {
		return nil, fail(stageConcurrency, http.StatusServiceUnavailable,
			fmt.Errorf("no free slot under the namespace's concurrency cap: %w", err))
	}
	defer release()

	sr, err := resolveSandboxRequest(ctx, d.k8sClient, d.llmAPIKey, agentCRD, req, llmEnv)
	if err != nil {
		return nil, fail(stageResolve, http.StatusBadRequest, err)
	}
	active := metrics.SandboxesActive.WithLabelValues(ns)
	active.Inc()
	defer active.Dec()
	prepared, err := d.backend.Prepare(ctx, sandbox.PrepareRequest{
		Workspace:   workspace,
		Credentials: sr.creds,
		Hosts:       append(sr.hosts, d.namespaces.Hosts(ns)...),
	})
	if prepared != nil && prepared.Handle != nil {
		named(prepared.Handle.Sandbox)
		defer d.cleanup(ns, prepared.Handle)
	}
	if err != nil {
		return nil, fail(stagePrepare, http.StatusInternalServerError, err)
	}
	if err := sr.applyPlaceholders(prepared.Placeholders); err != nil {
		return nil, fail(stagePrepare, http.StatusInternalServerError, err)
	}
	body, err := json.Marshal(sr.req)
	if err != nil {
		return nil, fail(stagePrepare, http.StatusInternalServerError, err)
	}

	start := d.now()
	ready := false
	resp, err := d.backend.Run(ctx, prepared.Handle, sandbox.RunRequest{
		Path:        "/api/exec",
		ContentType: "application/json",
		Body:        body,
		OnReady: func() {
			ready = true
			metrics.SandboxReadySeconds.WithLabelValues(ns).Observe(d.now().Sub(start).Seconds())
		},
	})
	if err != nil {
		stage := stageRun
		if !ready {
			stage = stageCreate
		}
		return nil, fail(stage, http.StatusInternalServerError, err)
	}
	return resp, nil
}

// authorize checks that the caller's ServiceAccount may use the Agent. The invoke grant the
// middleware checks is one grant in the release namespace, so it doesn't bound which namespace's
// Agents a caller names.
func (d *SandboxDispatcher) authorize(ctx context.Context, agentCRD *ottoflowv1alpha1.Agent) error {
	user := auth.ServiceAccountFromContext(ctx)
	if user == "" {
		return fail(stageAuthorize, http.StatusUnauthorized, errors.New("no authenticated caller"))
	}
	sar := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
		User:   user,
		Groups: serviceAccountGroups(user),
		ResourceAttributes: &authorizationv1.ResourceAttributes{
			Namespace: agentCRD.Namespace,
			Verb:      "use",
			Group:     ottoflowv1alpha1.GroupVersion.Group,
			Resource:  "agents",
			Name:      agentCRD.Name,
		},
	}}
	res, err := d.sar.Create(ctx, sar, metav1.CreateOptions{})
	if err != nil {
		return fail(stageAuthorize, http.StatusInternalServerError, fmt.Errorf("permission check failed: %w", err))
	}
	if !res.Status.Allowed {
		return fail(stageAuthorize, http.StatusForbidden, fmt.Errorf(
			"%s may not use agents.%s %q in namespace %s", user, ottoflowv1alpha1.GroupVersion.Group,
			agentCRD.Name, agentCRD.Namespace))
	}
	return nil
}

// serviceAccountGroups returns the groups Kubernetes puts every ServiceAccount in, so the review
// matches bindings to those groups as TokenReview's answer would.
func serviceAccountGroups(user string) []string {
	groups := []string{"system:serviceaccounts", "system:authenticated"}
	if rest, ok := strings.CutPrefix(user, "system:serviceaccount:"); ok {
		if ns, _, ok := strings.Cut(rest, ":"); ok {
			groups = append(groups, "system:serviceaccounts:"+ns)
		}
	}
	return groups
}

func (d *SandboxDispatcher) cleanup(namespace string, h *sandbox.Handle) {
	ctx, cancel := context.WithTimeout(context.Background(), sandboxCleanupTimeout)
	defer cancel()
	if err := d.backend.Cleanup(ctx, h); err != nil {
		metrics.SandboxFailuresTotal.WithLabelValues(namespace, stageCleanup).Inc()
		klog.ErrorS(err, "Sandbox cleanup failed; the reaper retries it", "handle", h.String())
	}
}
