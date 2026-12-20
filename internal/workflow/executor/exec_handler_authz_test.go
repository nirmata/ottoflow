/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package executor

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	authorizationv1 "k8s.io/api/authorization/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
	"github.com/nirmata/ottoflow/internal/agent"
	"github.com/nirmata/ottoflow/internal/auth"
)

var testCaller = auth.Caller{
	User:   "system:serviceaccount:team-a:wf-runner",
	Groups: []string{"system:serviceaccounts", "system:serviceaccounts:team-a", "system:authenticated"},
}

// sarClient returns a clientset whose SubjectAccessReviews answer allowed, or fail with err, and
// a pointer to the last review it received.
func sarClient(allowed bool, err error) (*k8sfake.Clientset, *authorizationv1.SubjectAccessReview) {
	got := &authorizationv1.SubjectAccessReview{}
	c := k8sfake.NewSimpleClientset()
	c.PrependReactor("create", "subjectaccessreviews", func(a k8stesting.Action) (bool, runtime.Object, error) {
		sar := a.(k8stesting.CreateAction).GetObject().(*authorizationv1.SubjectAccessReview)
		*got = *sar.DeepCopy()
		if err != nil {
			return true, nil, err
		}
		sar.Status.Allowed = allowed
		return true, sar, nil
	})
	return c, got
}

func withCaller(h http.Handler, c auth.Caller) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(w, r.WithContext(auth.WithCaller(r.Context(), c)))
	})
}

func authzHandler(
	t *testing.T, allowed bool, sarErr error,
) (*ExecHandler, *agent.MockAgentExecutor, *authorizationv1.SubjectAccessReview) {
	t.Helper()
	a := &ottoflowv1alpha1.Agent{
		ObjectMeta: metav1.ObjectMeta{Name: "helper", Namespace: "team-b"},
		Spec:       ottoflowv1alpha1.AgentSpec{Prompt: "p", ModelProvider: "openai"},
	}
	k8sClient := fake.NewClientBuilder().WithScheme(buildExecTestScheme()).WithObjects(a).Build()
	mock := agent.NewMockAgentExecutor()
	mock.SetDefaultResponse("ok")
	c, got := sarClient(allowed, sarErr)
	return NewExecHandler(NewOttoFlowAgentExecutorWithAgentExecutor(k8sClient, mock),
		c.AuthorizationV1().SubjectAccessReviews()), mock, got
}

func postExec(h http.Handler, path string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewBufferString(`{"prompt":"x"}`))
	// A header naming another identity must not change who is checked.
	req.Header.Set("Impersonate-User", "system:admin")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func TestExecHandlerAgentUseAllowed(t *testing.T) {
	h, mock, got := authzHandler(t, true, nil)
	rr := postExec(withCaller(h, testCaller), "/team-b/helper")
	if rr.Code != http.StatusOK {
		t.Fatalf("code = %d, body %s", rr.Code, rr.Body)
	}
	if len(mock.GetCallHistory()) != 1 {
		t.Fatalf("agent ran %d times, want 1", len(mock.GetCallHistory()))
	}
	want := authorizationv1.SubjectAccessReviewSpec{
		User:   testCaller.User,
		Groups: testCaller.Groups,
		ResourceAttributes: &authorizationv1.ResourceAttributes{
			Namespace: "team-b", Verb: "use", Group: "ottoflow.nirmata.io", Resource: "agents", Name: "helper",
		},
	}
	if got.Spec.User != want.User || strings.Join(got.Spec.Groups, ",") != strings.Join(want.Groups, ",") ||
		*got.Spec.ResourceAttributes != *want.ResourceAttributes {
		t.Fatalf("SubjectAccessReview spec = %+v (%+v), want %+v (%+v)",
			got.Spec, got.Spec.ResourceAttributes, want, want.ResourceAttributes)
	}
}

func TestExecHandlerAgentUseDenied(t *testing.T) {
	var logs bytes.Buffer
	klog.LogToStderr(false)
	klog.SetOutput(&logs)
	t.Cleanup(func() { klog.SetOutput(os.Stderr); klog.LogToStderr(true) })

	h, mock, _ := authzHandler(t, false, nil)
	rr := postExec(withCaller(h, testCaller), "/team-b/helper")
	klog.Flush()
	if line := logs.String(); !strings.HasPrefix(line, "W") ||
		!strings.Contains(line, testCaller.User) || !strings.Contains(line, "agents.ottoflow.nirmata.io/helper") ||
		!strings.Contains(line, "namespace team-b") {
		t.Fatalf("denial log = %q, want a warning naming the caller, agent, and namespace", line)
	}
	if rr.Code != http.StatusForbidden || !strings.Contains(rr.Body.String(), "may not use agents.ottoflow.nirmata.io") {
		t.Fatalf("code = %d, body %s; want 403 naming the missing grant", rr.Code, rr.Body)
	}
	if len(mock.GetCallHistory()) != 0 {
		t.Fatal("agent ran after a denied check")
	}
}

// A denied caller gets 403 whether or not the Agent exists.
func TestExecHandlerAgentUseDeniedBeforeLookup(t *testing.T) {
	h, _, got := authzHandler(t, false, nil)
	rr := postExec(withCaller(h, testCaller), "/team-c/missing")
	if rr.Code != http.StatusForbidden {
		t.Fatalf("code = %d, body %s; want 403", rr.Code, rr.Body)
	}
	if ra := got.Spec.ResourceAttributes; ra == nil || ra.Namespace != "team-c" || ra.Name != "missing" {
		t.Fatalf("review checked %+v, want team-c/missing from the path", ra)
	}
}

func TestExecHandlerAgentUseReviewError(t *testing.T) {
	h, mock, _ := authzHandler(t, true, errors.New("apiserver unavailable"))
	rr := postExec(withCaller(h, testCaller), "/team-b/helper")
	if rr.Code != http.StatusServiceUnavailable || !strings.Contains(rr.Body.String(), "permission check failed") {
		t.Fatalf("code = %d, body %s; want 503 permission check failed", rr.Code, rr.Body)
	}
	if len(mock.GetCallHistory()) != 0 {
		t.Fatal("agent ran after a failed check")
	}
}

func TestExecHandlerAgentUseNoCaller(t *testing.T) {
	h, mock, got := authzHandler(t, true, nil)
	rr := postExec(h, "/team-b/helper")
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("code = %d, body %s; want 401", rr.Code, rr.Body)
	}
	if got.Spec.User != "" || len(mock.GetCallHistory()) != 0 {
		t.Fatal("a request with no authenticated caller reached the review or the agent")
	}
}
