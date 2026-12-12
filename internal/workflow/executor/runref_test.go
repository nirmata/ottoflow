/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
	"github.com/nirmata/ottoflow/internal/agent"
	"github.com/nirmata/ottoflow/internal/runref"
)

// refTestProvider needs no Nirmata credentials on the exec handler.
const refTestProvider = "openai"

// parentRunUID is the UID of the persisted WorkflowRun in the run reference specs.
const parentRunUID = "parent-uid"

// runRefRecorder records the run reference on each ExecuteAgent context.
type runRefRecorder struct {
	mu   sync.Mutex
	seen []runref.Ref
}

func (r *runRefRecorder) ExecuteAgent(ctx context.Context, _ *ottoflowv1alpha1.Agent, _ string, _ map[string]interface{}, _ string) (string, agent.AgentTokenUsage, error) {
	ref, _ := runref.From(ctx)
	r.mu.Lock()
	r.seen = append(r.seen, ref)
	r.mu.Unlock()
	return "ok", agent.AgentTokenUsage{}, nil
}

var _ = Describe("WorkflowRun and step reference", func() {
	const ns, agentName = "default", "ref-agent"
	var agentCRD *ottoflowv1alpha1.Agent

	BeforeEach(func() {
		agentCRD = &ottoflowv1alpha1.Agent{
			ObjectMeta: metav1.ObjectMeta{Name: agentName, Namespace: ns},
			Spec:       ottoflowv1alpha1.AgentSpec{Prompt: "p", ModelProvider: refTestProvider},
		}
	})

	It("is set on the agent context for each agent step", func() {
		run := &ottoflowv1alpha1.WorkflowRun{
			ObjectMeta: metav1.ObjectMeta{Name: "run", Namespace: ns, UID: types.UID("run-uid-1")},
			Spec:       ottoflowv1alpha1.WorkflowRunSpec{WorkflowRef: ottoflowv1alpha1.WorkflowRef{Name: "wf"}},
		}
		k8sClient := fake.NewClientBuilder().WithScheme(buildExecTestScheme()).WithObjects(agentCRD).Build()
		rec := &runRefRecorder{}
		e, err := NewWorkflowExecutorWithAgentExecutor(k8sClient, nil, nil, nil, run, rec, true, 0, 5, nil)
		Expect(err).NotTo(HaveOccurred())

		wf := &ottoflowv1alpha1.Workflow{
			ObjectMeta: metav1.ObjectMeta{Name: "wf", Namespace: ns},
			Spec: ottoflowv1alpha1.WorkflowSpec{Steps: []ottoflowv1alpha1.Step{
				{Name: "summarize", AgentRef: &ottoflowv1alpha1.StepAgentRef{Name: agentName}},
			}},
		}
		Expect(e.ExecuteWorkflow(GinkgoT().Context(), wf, run)).To(Succeed())
		Expect(rec.seen).To(Equal([]runref.Ref{{RunUID: "run-uid-1", Step: "summarize"}}))
	})

	runWith := func(wf *ottoflowv1alpha1.Workflow, objs ...client.Object) []runref.Ref {
		run := &ottoflowv1alpha1.WorkflowRun{
			ObjectMeta: metav1.ObjectMeta{Name: "run", Namespace: ns, UID: types.UID(parentRunUID)},
			Spec:       ottoflowv1alpha1.WorkflowRunSpec{WorkflowRef: ottoflowv1alpha1.WorkflowRef{Name: wf.Name}},
		}
		k8sClient := fake.NewClientBuilder().WithScheme(buildExecTestScheme()).WithObjects(append(objs, agentCRD)...).Build()
		rec := &runRefRecorder{}
		e, err := NewWorkflowExecutorWithAgentExecutor(k8sClient, nil, nil, nil, run, rec, true, 0, 5, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(e.ExecuteWorkflow(GinkgoT().Context(), wf, run)).To(Succeed())
		return rec.seen
	}

	It("names the persisted run and the caller path for an agent step in a referenced workflow", func() {
		sub := &ottoflowv1alpha1.Workflow{
			ObjectMeta: metav1.ObjectMeta{Name: "sub", Namespace: ns},
			Spec: ottoflowv1alpha1.WorkflowSpec{Steps: []ottoflowv1alpha1.Step{
				{Name: "inner", AgentRef: &ottoflowv1alpha1.StepAgentRef{Name: agentName}},
			}},
		}
		wf := &ottoflowv1alpha1.Workflow{
			ObjectMeta: metav1.ObjectMeta{Name: "wf", Namespace: ns},
			Spec: ottoflowv1alpha1.WorkflowSpec{Steps: []ottoflowv1alpha1.Step{
				{Name: "callA", WorkflowRef: &ottoflowv1alpha1.StepWorkflowRef{Name: "sub"}},
				{Name: "callB", DependsOn: []string{"callA"}, WorkflowRef: &ottoflowv1alpha1.StepWorkflowRef{Name: "sub"}},
				{Name: "fe", DependsOn: []string{"callB"}, ForEach: &ottoflowv1alpha1.StepForEach{
					Items: `["a"]`, Step: &ottoflowv1alpha1.StepForEachStep{WorkflowRef: &ottoflowv1alpha1.StepWorkflowRef{Name: "sub"}},
				}},
			}},
		}
		Expect(runWith(wf, sub)).To(Equal([]runref.Ref{
			{RunUID: parentRunUID, Step: "callA.inner"}, {RunUID: parentRunUID, Step: "callB.inner"}, {RunUID: parentRunUID, Step: "fe.inner"},
		}))
	})

	It("names the forEach step for its unnamed agent items", func() {
		loop := func(name string) ottoflowv1alpha1.Step {
			return ottoflowv1alpha1.Step{Name: name, ForEach: &ottoflowv1alpha1.StepForEach{
				Items: `["a","b"]`, MaxConcurrency: 1,
				Step: &ottoflowv1alpha1.StepForEachStep{AgentRef: &ottoflowv1alpha1.StepAgentRef{Name: agentName}},
			}}
		}
		second := loop("loopB")
		second.DependsOn = []string{"loopA"}
		wf := &ottoflowv1alpha1.Workflow{
			ObjectMeta: metav1.ObjectMeta{Name: "wf", Namespace: ns},
			Spec:       ottoflowv1alpha1.WorkflowSpec{Steps: []ottoflowv1alpha1.Step{loop("loopA"), second}},
		}
		a, b := runref.Ref{RunUID: parentRunUID, Step: "loopA"}, runref.Ref{RunUID: parentRunUID, Step: "loopB"}
		Expect(runWith(wf)).To(Equal([]runref.Ref{a, a, b, b}))
	})

	It("is sent to the exec endpoint by the runner", func() {
		// The handler echoes the received fields; the spec reads them from the response.
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req ExecRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(ExecResponse{Content: req.RunUID + "|" + req.Step})
		}))
		DeferCleanup(srv.Close)
		prev := testExecURLBase
		testExecURLBase = srv.URL
		DeferCleanup(func() { testExecURLBase = prev })
		GinkgoT().Setenv("NIRMATA_LLM_TOKEN", "fake-key-for-test")

		run := &ottoflowv1alpha1.WorkflowRun{ObjectMeta: metav1.ObjectMeta{Name: "run", Namespace: ns}}
		k8sClient := fake.NewClientBuilder().WithScheme(buildExecTestScheme()).WithObjects(agentCRD).Build()
		e, err := NewWorkflowExecutorWithAgentExecutor(k8sClient, nil, nil, nil, run, &execHTTPStub{}, false, 0, 5, nil)
		Expect(err).NotTo(HaveOccurred())

		ctx := runref.With(GinkgoT().Context(), runref.Ref{RunUID: "run-uid-2", Step: "fetch"})
		echoed, _, _, err := e.executeAgentViaExecHTTP(ctx, run, agentCRD, &ottoflowv1alpha1.StepAgentRef{Name: agentName}, "p", nil, "svc", "ottoflow")
		Expect(err).NotTo(HaveOccurred())
		Expect(echoed).To(Equal("run-uid-2|fetch"))
	})

	It("is put on the agent context by the exec handler, and absent when the runner sent none", func() {
		rec := &runRefRecorder{}
		h := newExecHandler(agentCRD, rec)
		path := fmt.Sprintf("/%s/%s", ns, agentName)
		env := map[string]string{"OPENAI_API_KEY": "test-key"}

		Expect(doExecPOST(h, path, ExecRequest{Prompt: "p", RunUID: "run-uid-3", Step: "act"}, env).Code).To(Equal(http.StatusOK))
		Expect(doExecPOST(h, path, ExecRequest{Prompt: "p"}, env).Code).To(Equal(http.StatusOK))
		Expect(rec.seen).To(Equal([]runref.Ref{{RunUID: "run-uid-3", Step: "act"}, {}}))
	})
})
