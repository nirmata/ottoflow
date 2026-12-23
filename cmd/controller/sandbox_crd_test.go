/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package main

import (
	"context"
	"testing"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func agentCRD(version string, served bool, specProps ...string) *apiextensionsv1.CustomResourceDefinition {
	props := map[string]apiextensionsv1.JSONSchemaProps{}
	for _, p := range specProps {
		props[p] = apiextensionsv1.JSONSchemaProps{Type: "string"}
	}
	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: agentCRDName},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
				Name:   version,
				Served: served,
				Schema: &apiextensionsv1.CustomResourceValidation{
					OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
						Properties: map[string]apiextensionsv1.JSONSchemaProps{
							"spec": {Properties: props},
						},
					},
				},
			}},
		},
	}
}

func TestCheckAgentCRDHasExecutionMode(t *testing.T) {
	tests := []struct {
		name    string
		crd     *apiextensionsv1.CustomResourceDefinition
		wantErr bool
	}{
		{"current CRD", agentCRD("v1alpha1", true, "modelProvider", "executionMode"), false},
		{"stale CRD", agentCRD("v1alpha1", true, "modelProvider"), true},
		{"version not served", agentCRD("v1alpha1", false, "executionMode"), true},
		{"other version only", agentCRD("v1beta1", true, "executionMode"), true},
		{"CRD missing", nil, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cs := fake.NewSimpleClientset()
			if tt.crd != nil {
				cs = fake.NewSimpleClientset(tt.crd)
			}
			err := checkAgentCRDHasExecutionMode(context.Background(), cs)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}
