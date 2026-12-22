/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package chart

import (
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"
)

const (
	kindDeployment = "Deployment"
	sandboxRepo    = "ghcr.io/example/agent-executor"
	sandboxDigest  = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
)

const sandboxOnValues = `agentExecutor:
  sandbox:
    enabled: true
    openshell:
      endpoint: openshell.openshell.svc:8080
      clientCertSecret: openshell-client
    executorImage:
      repository: ` + sandboxRepo + `
      digest: ` + sandboxDigest + `
    workspaces:
      sameName: true
      namespaces:
        team-with-a-long-name: team-a
    extraEgressHosts:
      team-a:
      - host: api.example.com
      - host: upload.example.com
        port: 8443
        access: read-write
    maxConcurrentPerNamespace: 4
`

type sandboxRender struct {
	pod       corev1.PodSpec
	configMap *corev1.ConfigMap
	output    string
}

func renderSandbox(t *testing.T, values string) (sandboxRender, error) {
	t.Helper()
	valuesFile := ""
	if values != "" {
		valuesFile = filepath.Join(t.TempDir(), "values.yaml")
		if err := os.WriteFile(valuesFile, []byte(values), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	output, err := helmTemplate(t, "ottoflow", valuesFile)
	if err != nil {
		return sandboxRender{}, err
	}
	r := sandboxRender{output: output}
	for _, doc := range splitYAMLDocs(output) {
		var d appsv1.Deployment
		if yaml.Unmarshal([]byte(doc), &d) == nil && d.Kind == kindDeployment && d.Name == "ottoflow-agent-executor" {
			r.pod = d.Spec.Template.Spec
		}
		var cm corev1.ConfigMap
		if yaml.Unmarshal([]byte(doc), &cm) == nil && cm.Kind == "ConfigMap" && cm.Name == "ottoflow-agent-executor-sandbox" {
			r.configMap = &cm
		}
	}
	if len(r.pod.Containers) == 0 {
		t.Fatal("agent-executor Deployment not rendered")
	}
	return r, nil
}

// A default install renders no sandbox flags, mounts, or ConfigMap.
func TestAgentExecutorSandbox_OffByDefault(t *testing.T) {
	r, err := renderSandbox(t, "")
	if err != nil {
		t.Fatalf("helm template failed: %v", err)
	}
	if r.configMap != nil {
		t.Error("sandbox ConfigMap rendered by default")
	}
	if strings.Contains(r.output, "--agent-sandbox-enabled") {
		t.Error("controller admits sandbox Agents by default")
	}
	for _, a := range r.pod.Containers[0].Args {
		if strings.HasPrefix(a, "--sandbox-") {
			t.Errorf("sandbox arg %q rendered by default", a)
		}
	}
	for _, v := range r.pod.Volumes {
		if v.Name == "openshell-tls" || v.Name == "sandbox-config" {
			t.Errorf("sandbox volume %q rendered by default", v.Name)
		}
	}
}

func TestAgentExecutorSandbox_On(t *testing.T) {
	r, err := renderSandbox(t, sandboxOnValues)
	if err != nil {
		t.Fatalf("helm template failed: %v", err)
	}
	if !strings.Contains(r.output, "- --agent-sandbox-enabled\n") {
		t.Error("controller arg --agent-sandbox-enabled missing")
	}
	c := r.pod.Containers[0]
	for _, want := range []string{
		"--sandbox-openshell-endpoint=openshell.openshell.svc:8080",
		"--sandbox-openshell-tls-dir=/etc/ottoflow/openshell-tls",
		"--sandbox-executor-image=" + sandboxRepo + "@" + sandboxDigest,
		"--sandbox-namespaces-config=/etc/ottoflow/sandbox/namespaces.yaml",
		"--sandbox-max-concurrent-per-namespace=4",
	} {
		found := false
		for _, a := range c.Args {
			found = found || a == want
		}
		if !found {
			t.Errorf("arg %q missing from %v", want, c.Args)
		}
	}

	mounts := map[string]string{}
	for _, m := range c.VolumeMounts {
		mounts[m.Name] = m.MountPath
	}
	if mounts["openshell-tls"] != "/etc/ottoflow/openshell-tls" || mounts["sandbox-config"] != "/etc/ottoflow/sandbox" {
		t.Errorf("sandbox mounts = %v", mounts)
	}
	for _, v := range r.pod.Volumes {
		switch v.Name {
		case "openshell-tls":
			if v.Secret == nil || v.Secret.SecretName != "openshell-client" {
				t.Errorf("openshell-tls volume = %+v, want Secret openshell-client", v.VolumeSource)
			}
		case "sandbox-config":
			if v.ConfigMap == nil || v.ConfigMap.Name != "ottoflow-agent-executor-sandbox" {
				t.Errorf("sandbox-config volume = %+v", v.VolumeSource)
			}
		}
	}

	if r.configMap == nil {
		t.Fatal("sandbox ConfigMap not rendered")
	}
	var got map[string]any
	if err := yaml.Unmarshal([]byte(r.configMap.Data["namespaces.yaml"]), &got); err != nil {
		t.Fatalf("namespaces.yaml: %v", err)
	}
	want := map[string]any{
		"sameNameWorkspaces": true,
		"workspaces":         map[string]any{"team-with-a-long-name": "team-a"},
		"extraEgressHosts": map[string]any{"team-a": []any{
			map[string]any{"host": "api.example.com", "port": float64(443), "access": "read-only"},
			map[string]any{"host": "upload.example.com", "port": float64(8443), "access": "read-write"},
		}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("namespaces.yaml = %v, want %v", got, want)
	}
}

// Without a repository override, sandboxes run the release agent-executor-sandbox image.
func TestAgentExecutorSandbox_DefaultRepository(t *testing.T) {
	r, err := renderSandbox(t, strings.Replace(sandboxOnValues, "repository: "+sandboxRepo+"\n", "", 1))
	if err != nil {
		t.Fatalf("helm template failed: %v", err)
	}
	want := "--sandbox-executor-image=ghcr.io/nirmata/ottoflow/agent-executor-sandbox@" + sandboxDigest
	if !slices.Contains(r.pod.Containers[0].Args, want) {
		t.Errorf("arg %q missing from %v", want, r.pod.Containers[0].Args)
	}
}

// Enabling sandbox mode without its required values, or with a bad preset, fails the render.
func TestAgentExecutorSandbox_RejectsInvalidValues(t *testing.T) {
	cases := map[string]struct{ from, to, wantErr string }{
		"no endpoint":    {"endpoint: openshell.openshell.svc:8080", "endpoint: \"\"", "openshell.endpoint is required"},
		"no cert":        {"clientCertSecret: openshell-client", "clientCertSecret: \"\"", "clientCertSecret is required"},
		"no repository":  {"repository: " + sandboxRepo, "repository: \"\"", "executorImage.repository is required"},
		"tag not digest": {"digest: " + sandboxDigest, "digest: v1.0.0", "executorImage.digest must be"},
		"bad access":     {"access: read-write", "access: write", "must be read-only, read-write, or full"},
		"no host":        {"- host: api.example.com", "- port: 443", "every entry needs a host"},
		"port not int":   {"port: 8443", "port: abc", "must be an integer from 1 to 65535"},
		"port too big":   {"port: 8443", "port: 70000", "must be an integer from 1 to 65535"},
		"port zero":      {"port: 8443", "port: 0", "must be an integer from 1 to 65535"},
		"bad workspace":  {": team-a", ": team--a", "must be a DNS label"},
		"long workspace": {": team-a", ": a-workspace-name-too-long", "must be a DNS label"},
		"zero max":       {"maxConcurrentPerNamespace: 4", "maxConcurrentPerNamespace: 0", "integer of at least 1"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := renderSandbox(t, strings.Replace(sandboxOnValues, tc.from, tc.to, 1))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("want error containing %q, got %v", tc.wantErr, err)
			}
		})
	}
}
