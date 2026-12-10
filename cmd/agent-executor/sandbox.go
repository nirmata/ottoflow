/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package main

import (
	"errors"
	"flag"
	"fmt"
	"path/filepath"

	osv1 "github.com/ai-openshell/sdk-go/openshell/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nirmata/ottoflow/internal/agent/sandbox"
	"github.com/nirmata/ottoflow/internal/workflow/executor"
)

// sandboxExecutorPath is the agent-executor binary in the ko-built executor image.
const sandboxExecutorPath = "/ko-app/agent-executor"

// sandboxFlags configure sandbox mode, which is on when the OpenShell endpoint is set.
type sandboxFlags struct {
	endpoint      string
	tlsDir        string
	image         string
	namespacesCfg string
	maxConcurrent int
}

func (f *sandboxFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&f.endpoint, "sandbox-openshell-endpoint", "",
		"OpenShell gateway gRPC endpoint (host:port). Setting it turns on sandbox mode for Agents with "+
			"spec.executionMode sandbox")
	fs.StringVar(&f.tlsDir, "sandbox-openshell-tls-dir", "",
		"Directory with the client certificate (tls.crt, tls.key) and the gateway CA (ca.crt) for OpenShell mTLS")
	fs.StringVar(&f.image, "sandbox-executor-image", "", "Image every sandbox runs, pinned by digest")
	fs.StringVar(&f.namespacesCfg, "sandbox-namespaces-config", "",
		"YAML file mapping namespaces to OpenShell workspaces and listing extra egress hosts per namespace")
	fs.IntVar(&f.maxConcurrent, "sandbox-max-concurrent-per-namespace", 10,
		"Maximum concurrent sandboxes per namespace; a call over the cap waits for a slot")
}

func (f *sandboxFlags) enabled() bool { return f.endpoint != "" }

func (f *sandboxFlags) dispatcher(
	k8sClient client.Client, clientset kubernetes.Interface, enableMockLLM bool,
) (*executor.SandboxDispatcher, error) {
	if f.tlsDir == "" || f.image == "" || f.namespacesCfg == "" {
		return nil, errors.New(
			"--sandbox-openshell-tls-dir, --sandbox-executor-image, and --sandbox-namespaces-config are required")
	}
	if f.maxConcurrent < 1 {
		return nil, errors.New("--sandbox-max-concurrent-per-namespace must be at least 1")
	}
	namespaces, err := executor.LoadSandboxNamespaces(f.namespacesCfg)
	if err != nil {
		return nil, err
	}
	c, err := osv1.NewClient(osv1.Config{
		Address: f.endpoint,
		TLS: &osv1.TLSConfig{
			CertFile: filepath.Join(f.tlsDir, "tls.crt"),
			KeyFile:  filepath.Join(f.tlsDir, "tls.key"),
			CAFile:   filepath.Join(f.tlsDir, "ca.crt"),
		},
	})
	if err != nil {
		return nil, fmt.Errorf("OpenShell client: %w", err)
	}
	backend, err := sandbox.NewOpenShell(c, sandbox.OpenShellConfig{
		Image:    f.image,
		Command:  standaloneCommand(enableMockLLM),
		Port:     defaultStandalonePort,
		Binaries: []string{sandboxExecutorPath},
	})
	if err != nil {
		return nil, err
	}
	return executor.NewSandboxDispatcher(k8sClient, clientset.AuthorizationV1().SubjectAccessReviews(),
		backend, backend, namespaces, f.maxConcurrent), nil
}

// standaloneCommand starts the executor in a sandbox. The sandbox runs the same Agents as service
// mode, so it accepts the mock provider exactly when this process does.
func standaloneCommand(enableMockLLM bool) []string {
	command := []string{sandboxExecutorPath, "--standalone"}
	if enableMockLLM {
		command = append(command, "--enable-mock-llm")
	}
	return command
}
