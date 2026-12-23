//go:build e2e

/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package e2e

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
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
	// The real-provider case runs only with a key; the agent-executor reads it from this Secret.
	llmCredentials := ""
	if key := os.Getenv(e2eOpenAIKeyEnv); key != "" {
		mustCreateSecret(namespace, e2eLLMCredentialsSecret, map[string]string{"OPENAI_API_KEY": key})
		llmCredentials = "\n  llmCredentialsSecret: " + e2eLLMCredentialsSecret
	}
	overlay := "\nagentExecutor:" + llmCredentials + fmt.Sprintf(`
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
        secretNames: [mcp-token, mcp-apikey, mcp-basic]
`, openshellEndpoint, openshellClientSecret, repo, digest, sandboxTenant, openshellWorkspace())
	dir, err := os.MkdirTemp("", "ottoflow-e2e-sandbox-")
	Expect(err).NotTo(HaveOccurred())
	path := filepath.Join(dir, "helm-values.yaml")
	Expect(os.WriteFile(path, append(base, overlay...), 0o600)).To(Succeed())
	return path
}

// sandboxBaseImage gives the sandbox executor image the /bin/sh the OpenShell supervisor needs
// to start a workload; the release image's base has no shell.
const sandboxBaseImage = "cgr.dev/chainguard/busybox@" +
	"sha256:d384a5f2b5d623cac874d0533fca06ade29325dc57369b72617668c31f5473ef"

func buildSandboxExecutorImage() string {
	GinkgoHelper()
	Expect(os.Setenv("KO_DEFAULTBASEIMAGE", sandboxBaseImage)).To(Succeed())
	defer func() { _ = os.Unsetenv("KO_DEFAULTBASEIMAGE") }()
	ref, err := buildAndLoadLocalImageResult("github.com/nirmata/ottoflow/cmd/agent-executor")
	Expect(err).NotTo(HaveOccurred())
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
// process started in it sees, which is where OpenShell puts credential placeholders, followed by
// stdioMCPMarkerFile if it exists. It waits until the output also holds want, and returns "" if
// ctx ends first.
func readSandboxEnv(ctx context.Context, c osv1.ClientInterface, want string) string {
	ws := openshellWorkspace()
	for ctx.Err() == nil {
		sandboxes, _ := c.Sandboxes().ListAll(ctx, ws)
		for _, sb := range sandboxes {
			if !strings.HasPrefix(sb.Name, sandboxNamePrefix) || sb.Status.Phase != osv1.SandboxReady {
				continue
			}
			cmd := "env; cat " + stdioMCPMarkerFile + " 2>/dev/null"
			stream, err := c.Exec().Stream(ctx, ws, sb.Name, []string{"/bin/sh", "-c", cmd})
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
			if strings.Contains(out.String(), "OF_CRED_") && strings.Contains(out.String(), want) {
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

// grantSandboxCallers creates the mcp-caller and exec-caller ServiceAccounts in ns with their
// grants, and lets every ServiceAccount in ns `use` its Agents, as runners and the exec caller
// must for a sandbox Agent.
func grantSandboxCallers(ns string) {
	GinkgoHelper()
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
}

// ensureSandboxTenant creates the tenant namespace with the grants sandbox specs need. A spec's
// cleanup deletes the namespace, and with it the agent-executor's Secret-access Role that the
// install put there, so this applies that Role and its binding again from the install manifest.
func ensureSandboxTenant() {
	GinkgoHelper()
	ensureNamespace(sandboxTenant)
	grantSandboxCallers(sandboxTenant)
	projectDir, err := utils.GetProjectDir()
	Expect(err).NotTo(HaveOccurred())
	manifest, err := os.ReadFile(filepath.Join(projectDir, manifestPath))
	Expect(err).NotTo(HaveOccurred())
	var docs []string
	for _, doc := range strings.Split(string(manifest), "\n---\n") {
		if strings.Contains(doc, "namespace: "+sandboxTenant+"\n") &&
			strings.Contains(doc, "name: ottoflow-agent-executor-secret-access\n") {
			docs = append(docs, doc)
		}
	}
	Expect(docs).To(HaveLen(2), "want the secret-access Role and RoleBinding for %s in %s", sandboxTenant, manifestPath)
	mustApplyYAML(strings.Join(docs, "\n---\n"))
}

// sandboxExecCaller returns a function that POSTs prompt to an Agent in ns on the
// agent-executor's exec endpoint as the exec-caller ServiceAccount.
func sandboxExecCaller(ns string) func(g Gomega, agentName, prompt string) sandboxExecResult {
	GinkgoHelper()
	pool := x509.NewCertPool()
	Expect(pool.AppendCertsFromPEM(agentExecutorCAPEM())).To(BeTrue())
	client := &http.Client{Timeout: 3 * time.Minute, Transport: &http.Transport{TLSClientConfig: &tls.Config{
		RootCAs:    pool,
		ServerName: agentExecutorServiceHost,
		MinVersion: tls.VersionTLS12,
	}}}
	aeURL := "https://" + portForward("svc/"+agentExecutorDeploymentDefault, namespace, "8443") + "/api/exec/" + ns + "/"
	execToken := serviceAccountToken(ns, "exec-caller")
	return func(g Gomega, agentName, prompt string) sandboxExecResult {
		body, err := json.Marshal(map[string]string{"prompt": prompt})
		g.Expect(err).NotTo(HaveOccurred())
		req, err := http.NewRequest(http.MethodPost, aeURL+agentName, strings.NewReader(string(body)))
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
}

// callInSandbox calls a sandbox Agent and reads its sandbox's environment while the call runs,
// since the sandbox lives only for the call; a call whose sandbox the reader missed is repeated.
// The reader waits for want in the sandbox's output, as readSandboxEnv does. check runs on every
// result.
func callInSandbox(
	osc osv1.ClientInterface,
	call func(g Gomega, agentName, prompt string) sandboxExecResult,
	agentName, prompt, want string,
	check func(g Gomega, res sandboxExecResult),
) (sandboxExecResult, string) {
	GinkgoHelper()
	var res sandboxExecResult
	var env string
	Eventually(func(g Gomega) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		envCh := make(chan string, 1)
		go func() { envCh <- readSandboxEnv(ctx, osc, want) }()
		res = call(g, agentName, prompt)
		cancel()
		env = <-envCh
		check(g, res)
		g.Expect(env).NotTo(BeEmpty(), "read no environment from the call's sandbox")
	}, 5*time.Minute, time.Second).Should(Succeed())
	return res, env
}

// expectOnlyPlaceholders checks that env holds none of secrets and exactly wantCreds
// credential variables, each a placeholder.
func expectOnlyPlaceholders(env string, wantCreds int, secrets ...string) {
	GinkgoHelper()
	// Plain boolean checks, so a failure never prints the environment or a secret.
	for i, s := range secrets {
		Expect(strings.Contains(env, s)).To(BeFalse(), "a real credential (secret %d) is in the sandbox environment", i)
	}
	creds := 0
	for _, line := range strings.Split(env, "\n") {
		if name, value, ok := strings.Cut(line, "="); ok && strings.HasPrefix(name, "OF_CRED_") {
			creds++
			Expect(strings.HasPrefix(value, sandboxPlaceholder)).To(BeTrue(),
				"credential %s in the sandbox is not a placeholder", name)
		}
	}
	Expect(creds).To(Equal(wantCreds), "want %d credentials in the sandbox", wantCreds)
}

// expectNoLeftovers waits until the workspace holds no prefixed sandbox, provider, or profile.
func expectNoLeftovers(osc osv1.ClientInterface) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		left, err := leftoverSandboxObjects(context.Background(), osc)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(left).To(BeEmpty())
	}, time.Minute, 2*time.Second).Should(Succeed())
}

func randomHex(n int) string {
	GinkgoHelper()
	b := make([]byte, n)
	_, err := rand.Read(b)
	Expect(err).NotTo(HaveOccurred())
	return hex.EncodeToString(b)
}

// deployMCPAuthServer runs test/e2e/mcpauthserver in ns behind a Service named name. With a
// header, the server refuses requests whose header value is not value; with none, it has no
// Secret and accepts every request.
func deployMCPAuthServer(ns, name, image, header, value string) {
	GinkgoHelper()
	if header != "" {
		mustCreateSecret(ns, name+"-expect", map[string]string{"header": header, "value": value})
	}
	mustApplyYAML(fmt.Sprintf(`
apiVersion: apps/v1
kind: Deployment
metadata:
  name: %[2]s
  namespace: %[1]s
spec:
  selector:
    matchLabels: {app: %[2]s}
  template:
    metadata:
      labels: {app: %[2]s}
    spec:
      containers:
        - name: server
          image: %[3]s
          imagePullPolicy: IfNotPresent
          env:
            - name: AUTH_HEADER
              valueFrom: {secretKeyRef: {name: %[2]s-expect, key: header, optional: true}}
            - name: AUTH_VALUE
              valueFrom: {secretKeyRef: {name: %[2]s-expect, key: value, optional: true}}
          ports: [{containerPort: 8080}]
          readinessProbe:
            tcpSocket: {port: 8080}
---
apiVersion: v1
kind: Service
metadata:
  name: %[2]s
  namespace: %[1]s
spec:
  selector: {app: %[2]s}
  ports: [{port: 8080, targetPort: 8080}]
`, ns, name, image))
}

// stdioMCPScript is a stdio MCP server in POSIX shell that needs only sh and sleep, so it runs in
// any sandbox image: the supervisor needs /bin/sh to start the executor. It answers initialize with the client's
// protocol version and lists one tool. When it lists, it writes stdioMCPMarker to
// stdioMCPMarkerFile and waits, so the sandbox reader sees the marker before the call ends.
const stdioMCPScript = `while IFS= read -r line; do
  case "$line" in *'"id":'*) ;; *) continue ;; esac
  id=${line#*'"id":'}; id=${id%%[,\}]*}
  case "$line" in
    *'"method":"initialize"'*)
      v=${line#*'"protocolVersion":"'}; v=${v%%'"'*}
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":"%s","capabilities":{"tools":{}},"serverInfo":{"name":"sh","version":"0.0.1"}}}\n' "$id" "$v" ;;
    *'"method":"tools/list"'*)
      echo ` + stdioMCPMarker + ` > ` + stdioMCPMarkerFile + `; sleep 2
      printf '{"jsonrpc":"2.0","id":%s,"result":{"tools":[{"name":"echo","inputSchema":{"type":"object"}}]}}\n' "$id" ;;
    *) printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id" ;;
  esac
done`

const (
	stdioMCPMarker     = "OTTOFLOW_E2E_STDIO_MCP_LISTED"
	stdioMCPMarkerFile = "/tmp/ottoflow-e2e-stdio-mcp"
)

// e2eOpenAIKeyEnv names the variable that holds an OpenAI API key for the real-provider case.
const e2eOpenAIKeyEnv = "E2E_OPENAI_API_KEY"

// e2eLLMCredentialsSecret holds the key from e2eOpenAIKeyEnv for the agent-executor.
const e2eLLMCredentialsSecret = "e2e-llm-credentials"

var _ = Describe("Agent sandbox mode", Label("sandbox"), func() {
	BeforeEach(func() {
		if !sandboxE2E() {
			Skip("needs the OpenShell harness; run make test-e2e-sandbox")
		}
	})

	It("runs an agentRef step as in service mode, with only placeholders inside and nothing left after", func() {
		ns := sandboxTenant
		By("granting the MCP caller, the exec caller, and the runner what they need")
		ensureSandboxTenant()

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
		call := sandboxExecCaller(ns)
		const prompt = "Report the cluster's health."
		var service sandboxExecResult
		Eventually(func(g Gomega) { service = call(g, "service-agent", prompt) }, time.Minute, 2*time.Second).
			Should(Succeed())
		Expect(service.Content).To(HavePrefix("mock response "))
		Expect(service.InputTokens).To(BeNumerically(">", 0))
		Expect(service.OutputTokens).To(BeNumerically(">", 0))

		osc := openshellClient()
		_, sandboxEnv := callInSandbox(osc, call, "sandbox-agent", prompt, "", func(g Gomega, res sandboxExecResult) {
			g.Expect(res).To(Equal(service), "the sandbox call's content or token usage differs")
		})

		By("checking that the sandbox held only placeholders")
		expectOnlyPlaceholders(sandboxEnv, 1, mcpToken)

		By("checking that no sandbox, provider, or profile is left in the workspace")
		expectNoLeftovers(osc)
	})

	It("reaches apiKey, basic, unauthenticated, and stdio MCP servers, with only placeholders inside", func() {
		ns := sandboxTenant
		ensureSandboxTenant()

		By("running MCP servers that refuse any request without their credential")
		ref, err := buildAndLoadLocalImageResult("github.com/nirmata/ottoflow/test/e2e/mcpauthserver")
		Expect(err).NotTo(HaveOccurred())
		apiKey := randomHex(16)
		user, password := "e2e-user", randomHex(16)
		basic := "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+password))
		deployMCPAuthServer(ns, "mcp-apikey", ref, "X-Api-Key", apiKey)
		deployMCPAuthServer(ns, "mcp-basic", ref, "Authorization", basic)
		deployMCPAuthServer(ns, "mcp-open", ref, "", "")
		for _, d := range []string{"mcp-apikey", "mcp-basic", "mcp-open"} {
			Expect(waitForDeploymentRollout(d, ns, 2*time.Minute)).To(Succeed())
		}
		mustCreateSecret(ns, "mcp-apikey", map[string]string{"token": apiKey})
		mustCreateSecret(ns, "mcp-basic", map[string]string{"username": user, "password": password})

		By("creating MCPServers for them, a stdio MCPServer, and a sandbox Agent that uses all four")
		httpServer := func(name, auth string) string {
			return fmt.Sprintf(`
apiVersion: ottoflow.nirmata.io/v1alpha1
kind: MCPServer
metadata:
  name: %[1]s
  namespace: %[2]s
spec:
  transport:
    type: http
    address: http://%[1]s.%[2]s.svc.cluster.local:8080/mcp
%[3]s---`, name, ns, auth)
		}
		script, err := json.Marshal(stdioMCPScript)
		Expect(err).NotTo(HaveOccurred())
		mustApplyYAML(httpServer("mcp-apikey", "  auth:\n    type: apiKey\n    secretRef: {name: mcp-apikey, key: token}\n") +
			httpServer("mcp-basic", "  auth:\n    type: basic\n    secretRef: {name: mcp-basic, key: password}\n") +
			httpServer("mcp-open", "") + fmt.Sprintf(`
apiVersion: ottoflow.nirmata.io/v1alpha1
kind: MCPServer
metadata:
  name: mcp-stdio
  namespace: %[1]s
spec:
  transport:
    type: stdio
    command: ["/bin/sh", "-c", %[2]s]
---
apiVersion: ottoflow.nirmata.io/v1alpha1
kind: Agent
metadata:
  name: sandbox-auth-agent
  namespace: %[1]s
spec:
  prompt: "List your tools."
  modelProvider: mock
  executionMode: sandbox
  mcpTools: [mcp-apikey, mcp-basic, mcp-open, mcp-stdio]
`, ns, script))

		By("calling the Agent, which lists every server's tools before it answers")
		osc := openshellClient()
		_, env := callInSandbox(osc, sandboxExecCaller(ns), "sandbox-auth-agent", "List your tools.",
			stdioMCPMarker, func(g Gomega, res sandboxExecResult) { g.Expect(res.Content).To(HavePrefix("mock response ")) })

		By("checking that the real credentials reached the servers")
		for _, d := range []string{"mcp-apikey", "mcp-basic"} {
			logs, err := kubectl("logs", "deploy/"+d, "-n", ns)
			Expect(err).NotTo(HaveOccurred(), logs)
			Expect(logs).To(ContainSubstring("authorized POST /mcp"), "%s saw no request with its credential", d)
		}
		logs, err := kubectl("logs", "deploy/mcp-open", "-n", ns)
		Expect(err).NotTo(HaveOccurred(), logs)
		Expect(logs).To(ContainSubstring("served POST /mcp"))
		Expect(strings.Contains(env, stdioMCPMarker)).To(BeTrue(), "the stdio MCP server listed no tools in the sandbox")

		By("checking that the sandbox held only placeholders for the apiKey and basic credentials")
		expectOnlyPlaceholders(env, 2, apiKey, password, strings.TrimPrefix(basic, "Basic "))

		expectNoLeftovers(osc)
	})

	It("runs a sandbox Agent against OpenAI with only a placeholder for the key inside", func() {
		key := os.Getenv(e2eOpenAIKeyEnv)
		if key == "" {
			Skip(e2eOpenAIKeyEnv + " is not set; set it to an OpenAI API key to run this case against the real provider")
		}
		ns := sandboxTenant
		ensureSandboxTenant()
		mustApplyYAML(fmt.Sprintf(`
apiVersion: ottoflow.nirmata.io/v1alpha1
kind: Agent
metadata:
  name: sandbox-openai-agent
  namespace: %s
spec:
  prompt: "Answer with one word."
  modelProvider: openai
  modelName: gpt-4o-mini
  executionMode: sandbox
`, ns))

		osc := openshellClient()
		_, env := callInSandbox(osc, sandboxExecCaller(ns), "sandbox-openai-agent", "Say hello.", "",
			func(g Gomega, res sandboxExecResult) {
				g.Expect(res.Content).NotTo(BeEmpty())
				g.Expect(res.InputTokens).To(BeNumerically(">", 0))
				g.Expect(res.OutputTokens).To(BeNumerically(">", 0))
			})
		expectOnlyPlaceholders(env, 1, key)
		expectNoLeftovers(osc)
	})
})
