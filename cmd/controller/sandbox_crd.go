/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package main

import (
	"context"
	"fmt"

	apiextensionsclient "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
)

// agentCRDName is the CustomResourceDefinition that defines Agents.
var agentCRDName = "agents." + ottoflowv1alpha1.GroupVersion.Group

// checkAgentCRDHasExecutionMode returns an error unless the installed Agent CRD's served
// v1alpha1 schema has spec.executionMode. Helm doesn't upgrade CRDs, and the API server prunes
// fields a stale schema lacks before admission, so a sandbox Agent would run in service mode.
func checkAgentCRDHasExecutionMode(ctx context.Context, cs apiextensionsclient.Interface) error {
	crd, err := cs.ApiextensionsV1().CustomResourceDefinitions().Get(ctx, agentCRDName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("reading CRD %s: %w", agentCRDName, err)
	}
	for _, v := range crd.Spec.Versions {
		if v.Name != ottoflowv1alpha1.GroupVersion.Version || !v.Served {
			continue
		}
		if v.Schema == nil || v.Schema.OpenAPIV3Schema == nil {
			break
		}
		if _, ok := v.Schema.OpenAPIV3Schema.Properties["spec"].Properties["executionMode"]; ok {
			return nil
		}
		break
	}
	return fmt.Errorf("the installed CRD %s has no spec.executionMode in its served %s schema: "+
		"apply the CRDs from this release before you turn on sandbox mode",
		agentCRDName, ottoflowv1alpha1.GroupVersion.Version)
}
