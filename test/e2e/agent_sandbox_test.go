//go:build e2e

/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package e2e

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	osv1 "github.com/ai-openshell/sdk-go/openshell/v1"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/nirmata/ottoflow/test/utils"
)

// The sandbox spec runs only on the cluster hack/openshell-kind.sh creates, through
// `make test-e2e-sandbox`, which sets E2E_SANDBOX=1.
const (
	sandboxTenant = "e2e-sandbox"
	// openshellNamespace and openshellEndpoint are where hack/openshell-kind.sh installs the gateway.
	openshellNamespace = "openshell"
	openshellEndpoint  = "openshell.openshell.svc:8080"
	// openshellClientSecret is the client certificate the OpenShell chart issues; the harness
	// makes its principal a Workspace Admin.
	openshellClientSecret = "openshell-client-tls"
	sandboxPlaceholder    = "openshell:resolve:env:"
	sandboxNamePrefix     = "of-"
)

func sandboxE2E() bool { return os.Getenv("E2E_SANDBOX") == "1" }

func kindCluster() string {
	if v := os.Getenv("KIND_CLUSTER"); v != "" {
		return v
	}
	return "kind"
}

func openshellWorkspace() string {
	if v := os.Getenv("OPENSHELL_WORKSPACE_NAME"); v != "" {
		return v
	}
	return "ottoflow"
}

// setKoPlatformToNode builds images for the node's architecture, so sandboxes run the executor
// natively rather than under emulation.
func setKoPlatformToNode() {
	GinkgoHelper()
	arch, err := kubectl("get", "nodes", "-o", "jsonpath={.items[0].status.nodeInfo.architecture}")
	Expect(err).NotTo(HaveOccurred(), arch)
	Expect(os.Setenv("KO_DEFAULTPLATFORMS", "linux/"+arch)).To(Succeed())
}

// setUpSandboxMode copies the OpenShell client certificate into the install namespace, pins the
// sandbox executor image by digest, and returns a values file that adds sandbox mode to baseValues.
func setUpSandboxMode(baseValues string) string {
	GinkgoHelper()
	var data strings.Builder
	for _, key := range []string{"ca.crt", "tls.crt", "tls.key"} {
		v, err := kubectl("get", "secret", openshellClientSecret, "-n", openshellNamespace,
			"-o", "jsonpath={.data."+strings.ReplaceAll(key, ".", `\.`)+"}")
		Expect(err).NotTo(HaveOccurred(), "reading %s/%s; run hack/openshell-kind.sh up first",
			openshellNamespace, openshellClientSecret)
		fmt.Fprintf(&data, "  %s: %s\n", key, v)
	}
	cmd := exec.Command("kubectl", "apply", "-f", "-")
	cmd.Stdin = strings.NewReader(fmt.Sprintf(
		"apiVersion: v1\nkind: Secret\nmetadata:\n  name: %s\n  namespace: %s\ntype: Opaque\ndata:\n%s",
		openshellClientSecret, namespace, data.String()))
	_, err := utils.Run(cmd)
	Expect(err).NotTo(HaveOccurred())

	repo, digest := pinImageByDigest(buildSandboxExecutorImage())

	// The chart's Secret-access Role for the agent-executor lives in the tenant namespace.
	_, _ = kubectl("create", "ns", sandboxTenant)

	projectDir, err := utils.GetProjectDir()
	Expect(err).NotTo(HaveOccurred())
	base, err := os.ReadFile(filepath.Join(projectDir, baseValues))
	Expect(err).NotTo(HaveOccurred())
	overlay := fmt.Sprintf(`
agentExecutor:
  args:
    - --enable-mock-llm
  sandbox:
    enabled: true
    openshell:
      endpoint: %s
      clientCertSecret: %s
    executorImage:
      repository: %s
      digest: %s
    workspaces:
      namespaces:
        %[5]s: %[6]s
rbac:
  secretAccess:
    agentExecutor:
      - namespace: %[5]s
        secretNames: [mcp-token]
`, openshellEndpoint, openshellClientSecret, repo, digest, sandboxTenant, openshellWorkspace())
	dir, err := os.MkdirTemp("", "ottoflow-e2e-sandbox-")
	Expect(err).NotTo(HaveOccurred())
	path := filepath.Join(dir, "helm-values.yaml")
	Expect(os.WriteFile(path, append(base, overlay...), 0o600)).To(Succeed())
	return path
}

// buildSandboxExecutorImage builds the release agent-executor-sandbox image with its Makefile
// target, for the node's platform, and loads it into the kind cluster.
func buildSandboxExecutorImage() string {
	GinkgoHelper()
	args := []string{"-s", "ko-build-agent-executor-sandbox", "KO_DOCKER_REPO=ko.local",
		"SANDBOX_EXECUTOR_PLATFORMS=" + os.Getenv("KO_DEFAULTPLATFORMS")}
	if ko, err := exec.LookPath("ko"); err == nil {
		args = append(args, "KO="+ko)
	}
	out, err := utils.Run(exec.Command("make", args...))
	Expect(err).NotTo(HaveOccurred())
	lines := utils.GetNonEmptyLines(string(out))
	Expect(lines).NotTo(BeEmpty())
	ref := lines[len(lines)-1]
	Expect(utils.LoadImageToKindClusterWithName(ref)).To(Succeed())
	return ref
}

var imageDigest = regexp.MustCompile(`sha256:[a-f0-9]{64}`)

// pinImageByDigest names the kind-loaded image by its manifest digest on every node. kind load
// records only the tag, and the gateway runs sandboxes from an image pinned by digest.
func pinImageByDigest(ref string) (string, string) {
	GinkgoHelper()
	repo := ref[:strings.LastIndex(ref, ":")]
	nodes, err := utils.Run(exec.Command("kind", "get", "nodes", "--name", kindCluster()))
	Expect(err).NotTo(HaveOccurred())
	var digest string
	for _, node := range utils.GetNonEmptyLines(string(nodes)) {
		out, err := utils.Run(exec.Command("docker", "exec", node, "ctr", "-n", "k8s.io", "images", "ls", "name=="+ref))
		Expect(err).NotTo(HaveOccurred())
		d := imageDigest.FindString(string(out))
		Expect(d).NotTo(BeEmpty(), "no digest for %s on node %s: %s", ref, node, out)
		Expect(digest == "" || digest == d).To(BeTrue(), "nodes disagree on the digest of %s", ref)
		digest = d
		_, err = utils.Run(exec.Command("docker", "exec", node, "ctr", "-n", "k8s.io", "images", "tag", "--force",
			ref, repo+"@"+digest))
		Expect(err).NotTo(HaveOccurred())
	}
	return repo, digest
}

// openshellClient connects to the harness gateway from the host with the CLI's mTLS bundle.
func openshellClient() osv1.ClientInterface {
	GinkgoHelper()
	projectDir, err := utils.GetProjectDir()
	Expect(err).NotTo(HaveOccurred())
	port := os.Getenv("OPENSHELL_GATEWAY_PORT")
	if port == "" {
		port = "18080"
	}
	mtls := filepath.Join(projectDir, "bin", "openshell-kind", kindCluster(), "config", "openshell", "gateways",
		kindCluster(), "mtls")
	c, err := osv1.NewClient(osv1.Config{
		Address: "127.0.0.1:" + port,
		TLS: &osv1.TLSConfig{
			CertFile: filepath.Join(mtls, "tls.crt"),
			KeyFile:  filepath.Join(mtls, "tls.key"),
			CAFile:   filepath.Join(mtls, "ca.crt"),
		},
	})
	Expect(err).NotTo(HaveOccurred())
	return c
}

// leftoverSandboxObjects lists the sandboxes, providers, and profiles in the workspace that
// the gateway names with its prefix.
func leftoverSandboxObjects(ctx context.Context, c osv1.ClientInterface) ([]string, error) {
	ws := openshellWorkspace()
	var out []string
	sandboxes, err := c.Sandboxes().ListAll(ctx, ws)
	if err != nil {
		return nil, err
	}
	for _, s := range sandboxes {
		if strings.HasPrefix(s.Name, sandboxNamePrefix) {
			out = append(out, "sandbox "+s.Name)
		}
	}
	providers, err := c.Providers().ListAll(ctx, ws)
	if err != nil {
		return nil, err
	}
	for _, p := range providers {
		if strings.HasPrefix(p.Name, sandboxNamePrefix) {
			out = append(out, "provider "+p.Name)
		}
	}
	profiles, err := c.Providers().Profiles().ListAll(ctx, ws)
	if err != nil {
		return nil, err
	}
	for _, p := range profiles {
		if strings.HasPrefix(p.ID, sandboxNamePrefix) {
			out = append(out, "profile "+p.ID)
		}
	}
	return out, nil
}

// readSandboxEnv waits for a ready sandbox the gateway created and returns the environment a
// process started in it sees, which is where OpenShell puts credential placeholders. It returns
// "" if ctx ends first.
func readSandboxEnv(ctx context.Context, c osv1.ClientInterface) string {
	ws := openshellWorkspace()
	for ctx.Err() == nil {
		sandboxes, _ := c.Sandboxes().ListAll(ctx, ws)
		for _, sb := range sandboxes {
			if !strings.HasPrefix(sb.Name, sandboxNamePrefix) || sb.Status.Phase != osv1.SandboxReady {
				continue
			}
			stream, err := c.Exec().Stream(ctx, ws, sb.Name, []string{"/bin/sh", "-c", "env"})
			if err != nil {
				continue
			}
			var out strings.Builder
			for {
				chunk, err := stream.Next()
				if err != nil {
					break
				}
				if chunk.Stream == osv1.StreamStdout {
					out.Write(chunk.Data)
				}
			}
			_ = stream.Close()
			if strings.Contains(out.String(), "OF_CRED_") {
				return out.String()
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return ""
}

// sandboxExecResult is the agent-executor's ExecResponse.
type sandboxExecResult struct {
	Content      string `json:"content"`
	InputTokens  int64  `json:"inputTokens"`
	OutputTokens int64  `json:"outputTokens"`
}

var _ = Describe("Agent sandbox mode", Label("sandbox"), func() {
	BeforeEach(func() {
		if !sandboxE2E() {
			Skip("needs the OpenShell harness; run make test-e2e-sandbox")
		}
	})

	It("runs an agentRef step as in service mode, with only placeholders inside and nothing left after", func() {
		ns := sandboxTenant
		ensureNamespace(ns)

		By("granting the MCP caller, the exec caller, and the runner what they need")
		// Runners and the exec caller need `use` on the sandbox Agent; ServiceAccounts in the
		// namespace get it through their group.
		mustApplyYAML(fmt.Sprintf(`
apiVersion: v1
kind: ServiceAccount
metadata:
  name: mcp-caller
  namespace: %[1]s
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: exec-caller
  namespace: %[1]s
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: e2e-sandbox-mcp-caller
  namespace: %[2]s
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: ottoflow-mcp-caller}
subjects: [{kind: ServiceAccount, name: mcp-caller, namespace: %[1]s}]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: e2e-sandbox-exec-caller
  namespace: %[2]s
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: ottoflow-agent-executor-caller}
subjects: [{kind: ServiceAccount, name: exec-caller, namespace: %[1]s}]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: agent-user
  namespace: %[1]s
rules:
  - apiGroups: [ottoflow.nirmata.io]
    resources: [agents]
    verbs: [use]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: agent-user
  namespace: %[1]s
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: agent-user}
subjects: [{kind: Group, apiGroup: rbac.authorization.k8s.io, name: "system:serviceaccounts:%[1]s"}]
`, ns, namespace))

		// The MCP server is OttoFlow's own endpoint, which accepts only a ServiceAccount token
		// with the mcp-caller grant, so listing its tools proves the real token reached it.
		mcpToken := serviceAccountToken(ns, "mcp-caller")
		mustCreateSecret(ns, "mcp-token", map[string]string{"token": mcpToken})

		By("creating a service Agent and a sandbox Agent that differ only in executionMode")
		agent := func(name, mode string) string {
			return fmt.Sprintf(`
apiVersion: ottoflow.nirmata.io/v1alpha1
kind: Agent
metadata:
  name: %s
  namespace: %s
spec:
  prompt: "Report the cluster's health."
  modelProvider: mock
  executionMode: %s
  mcpTools: [ottoflow-self]
`, name, ns, mode)
		}
		mustApplyYAML(fmt.Sprintf(`
apiVersion: ottoflow.nirmata.io/v1alpha1
kind: MCPServer
metadata:
  name: ottoflow-self
  namespace: %[1]s
spec:
  transport:
    type: http
    # The fully qualified name: the sandbox resolver applies no cluster search domains.
    address: http://ottoflow-mcp.%[2]s.svc.cluster.local:8084/mcp
  auth:
    type: bearer
    secretRef:
      name: mcp-token
      key: token
---%[3]s---%[4]s`, ns, namespace, agent("service-agent", "service"), agent("sandbox-agent", "sandbox")))
		mustApplyYAML(fmt.Sprintf(`
apiVersion: ottoflow.nirmata.io/v1alpha1
kind: Workflow
metadata:
  name: sandbox-wf
  namespace: %[1]s
spec:
  steps:
    - name: service
      agentRef:
        name: service-agent
      outputs:
        - name: serviceResponse
          expression: agentResponse
    - name: sandbox
      agentRef:
        name: sandbox-agent
      outputs:
        - name: sandboxResponse
          expression: agentResponse
  outputs:
    - name: serviceResponse
      expression: variables.serviceResponse
    - name: sandboxResponse
      expression: variables.sandboxResponse
`, ns))

		By("running the Workflow")
		mustApplyYAML(fmt.Sprintf(`
apiVersion: ottoflow.nirmata.io/v1alpha1
kind: WorkflowRun
metadata:
  name: sandbox-run
  namespace: %[1]s
spec:
  workflowRef:
    name: sandbox-wf
    namespace: %[1]s
`, ns))
		Eventually(func() string { return runPhase(ns, "sandbox-run") }, 5*time.Minute, 2*time.Second).
			Should(BeElementOf("Succeeded", "Failed"))
		Expect(runPhase(ns, "sandbox-run")).To(Equal("Succeeded"), runDiagnostics(ns, "sandbox-run"))

		serviceOut := runOutput(ns, "sandbox-run", "serviceResponse")
		Expect(serviceOut).To(HavePrefix("mock response "), runDiagnostics(ns, "sandbox-run"))
		Expect(runOutput(ns, "sandbox-run", "sandboxResponse")).To(Equal(serviceOut),
			"the sandbox step's output differs from the service step's")

		By("calling both Agents on the exec endpoint to compare token usage, which runs don't record")
		pool := x509.NewCertPool()
		Expect(pool.AppendCertsFromPEM(agentExecutorCAPEM())).To(BeTrue())
		client := &http.Client{Timeout: 3 * time.Minute, Transport: &http.Transport{TLSClientConfig: &tls.Config{
			RootCAs:    pool,
			ServerName: agentExecutorServiceHost,
			MinVersion: tls.VersionTLS12,
		}}}
		aeURL := "https://" + portForward("svc/"+agentExecutorDeploymentDefault, namespace, "8443") + "/api/exec/" + ns + "/"
		execToken := serviceAccountToken(ns, "exec-caller")
		call := func(g Gomega, agentName string) sandboxExecResult {
			req, err := http.NewRequest(http.MethodPost, aeURL+agentName,
				strings.NewReader(`{"prompt":"Report the cluster's health."}`))
			g.Expect(err).NotTo(HaveOccurred())
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+execToken)
			resp, err := client.Do(req)
			g.Expect(err).NotTo(HaveOccurred())
			defer func() { _ = resp.Body.Close() }()
			b, _ := io.ReadAll(resp.Body)
			g.Expect(resp.StatusCode).To(Equal(http.StatusOK), "body: %s", b)
			var res sandboxExecResult
			g.Expect(json.Unmarshal(b, &res)).To(Succeed())
			return res
		}
		var service sandboxExecResult
		Eventually(func(g Gomega) { service = call(g, "service-agent") }, time.Minute, 2*time.Second).Should(Succeed())
		Expect(service.Content).To(HavePrefix("mock response "))
		Expect(service.InputTokens).To(BeNumerically(">", 0))
		Expect(service.OutputTokens).To(BeNumerically(">", 0))

		// The sandbox lives only for the call, so read its environment while the call runs; a
		// call whose sandbox the reader missed is repeated.
		osc := openshellClient()
		var sandboxEnv string
		Eventually(func(g Gomega) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			envCh := make(chan string, 1)
			go func() { envCh <- readSandboxEnv(ctx, osc) }()
			res := call(g, "sandbox-agent")
			cancel()
			sandboxEnv = <-envCh
			g.Expect(res).To(Equal(service), "the sandbox call's content or token usage differs")
			g.Expect(sandboxEnv).NotTo(BeEmpty(), "read no environment from the call's sandbox")
		}, 5*time.Minute, time.Second).Should(Succeed())

		By("checking that the sandbox held only placeholders")
		Expect(sandboxEnv).NotTo(ContainSubstring(mcpToken), "the real MCP token is in the sandbox environment")
		creds := 0
		for _, line := range strings.Split(sandboxEnv, "\n") {
			if name, value, ok := strings.Cut(line, "="); ok && strings.HasPrefix(name, "OF_CRED_") {
				creds++
				Expect(value).To(HavePrefix(sandboxPlaceholder), "credential %s in the sandbox is not a placeholder", name)
			}
		}
		Expect(creds).To(Equal(1), "want exactly the MCP credential in the sandbox:\n%s", sandboxEnv)

		By("checking that no sandbox, provider, or profile is left in the workspace")
		Eventually(func(g Gomega) {
			left, err := leftoverSandboxObjects(context.Background(), osc)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(left).To(BeEmpty())
		}, time.Minute, 2*time.Second).Should(Succeed())
	})
})
