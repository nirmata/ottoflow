//go:build e2e

/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package e2e

import (
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Sandbox mode has no backend yet, so the webhook must refuse an Agent that asks for it,
// and Agents with executionMode service or unset must still run their steps.
var _ = Describe("Agent executionMode", func() {

	const ns = "e2e-agent-execution-mode"

	BeforeEach(func() {
		ensureNamespace(ns)
	})

	It("rejects a sandbox Agent and runs service and unset Agents", func() {
		By("applying an Agent with executionMode sandbox")
		err := applyYAML(fmt.Sprintf(`
apiVersion: ottoflow.nirmata.io/v1alpha1
kind: Agent
metadata:
  name: sandbox-agent
  namespace: %s
spec:
  prompt: "You are a probe."
  modelProvider: openai
  executionMode: sandbox
`, ns))
		Expect(err).To(HaveOccurred(), "the webhook admitted an Agent with executionMode sandbox")
		// The error text embeds the manifest, so match the validator's own message.
		Expect(err.Error()).To(ContainSubstring(`is not supported yet; use "service" or remove the field`))

		By("running a workflow with a service Agent and an unset Agent")
		// The Agents have no LLM credentials on purpose: an HTTP-level error from the
		// agent-executor shows the step reached service mode. failurePolicy Continue lets
		// the run finish Succeeded.
		mustApplyYAML(fmt.Sprintf(`
apiVersion: ottoflow.nirmata.io/v1alpha1
kind: Agent
metadata:
  name: service-agent
  namespace: %[1]s
spec:
  prompt: "You are a probe."
  modelProvider: openai
  executionMode: service
---
apiVersion: ottoflow.nirmata.io/v1alpha1
kind: Agent
metadata:
  name: unset-agent
  namespace: %[1]s
spec:
  prompt: "You are a probe."
  modelProvider: openai
---
apiVersion: ottoflow.nirmata.io/v1alpha1
kind: Workflow
metadata:
  name: execution-mode-wf
  namespace: %[1]s
spec:
  steps:
    - name: askService
      failurePolicy: Continue
      agentRef:
        name: service-agent
    - name: askUnset
      failurePolicy: Continue
      agentRef:
        name: unset-agent
`, ns))
		mustApplyYAML(fmt.Sprintf(`
apiVersion: ottoflow.nirmata.io/v1alpha1
kind: WorkflowRun
metadata:
  name: execution-mode-run
  namespace: %[1]s
spec:
  workflowRef:
    name: execution-mode-wf
    namespace: %[1]s
`, ns))

		expectRunSucceeds(ns, "execution-mode-run", 4*time.Minute)
		for _, step := range []string{"askService", "askUnset"} {
			// A router refusal also comes back as "exec endpoint returned", so rule it out.
			Expect(stepMessage(ns, "execution-mode-run", step)).To(SatisfyAll(
				ContainSubstring("exec endpoint returned"), Not(ContainSubstring("agent config rejected"))),
				"step %s did not reach the agent-executor in service mode.%s", step,
				runDiagnostics(ns, "execution-mode-run"))
		}
	})
})
