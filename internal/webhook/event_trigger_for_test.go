/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package webhook

import (
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
)

func eventForWorkflow(filter string, d time.Duration) *ottoflowv1alpha1.Workflow {
	return &ottoflowv1alpha1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Name: "wf", Namespace: "default"},
		Spec: ottoflowv1alpha1.WorkflowSpec{
			Triggers: []ottoflowv1alpha1.Trigger{{Event: &ottoflowv1alpha1.EventTrigger{
				Resources: []ottoflowv1alpha1.EventResource{{APIVersion: "v1", Kind: "Pod", Namespace: "default"}},
				CELFilter: filter,
				For:       &metav1.Duration{Duration: d},
			}}},
		},
	}
}

func TestValidateEventTriggerFor(t *testing.T) {
	for name, tc := range map[string]struct {
		filter  string
		d       time.Duration
		wantErr string
	}{
		"5m with filter":    {filter: "true", d: 5 * time.Minute},
		"no upper bound":    {filter: "true", d: 30 * 24 * time.Hour},
		"missing filter":    {d: 5 * time.Minute, wantErr: "requires celFilter"},
		"zero duration":     {filter: "true", wantErr: "positive"},
		"negative duration": {filter: "true", d: -time.Minute, wantErr: "positive"},
	} {
		t.Run(name, func(t *testing.T) {
			err := validateEventTriggerFor(eventForWorkflow(tc.filter, tc.d))
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want containing %q", err, tc.wantErr)
			}
		})
	}
}
