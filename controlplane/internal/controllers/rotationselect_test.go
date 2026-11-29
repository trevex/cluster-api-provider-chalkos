/*
Copyright 2026 Niklas Voss.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controllers

import (
	"testing"
	"time"

	"github.com/trevex/chalkos/pkg/clustersecrets"
	"github.com/trevex/chalkos/pkg/sdk/rotation"

	controlplanev1 "github.com/trevex/cluster-api-provider-chalkos/controlplane/api/v1alpha1"
	"github.com/trevex/cluster-api-provider-chalkos/pkg/secrets"
)

// withRotations is a ChalkosControlPlane whose spec.rotations are rs.
func withRotations(rs ...controlplanev1.ChalkosControlPlaneRotation) *controlplanev1.ChalkosControlPlane {
	return &controlplanev1.ChalkosControlPlane{Spec: controlplanev1.ChalkosControlPlaneSpec{Rotations: rs}}
}

func TestChooseRotation(t *testing.T) {
	ca := controlplanev1.ChalkosControlPlaneRotation{ID: "ca", Kind: controlplanev1.RotateKubernetesCA, Proceed: controlplanev1.ProceedSwitch}
	os := controlplanev1.ChalkosControlPlaneRotation{ID: "os", Kind: controlplanev1.RotateOSCA, Proceed: controlplanev1.ProceedAccept}
	running := &clustersecrets.Rotation{Kind: clustersecrets.RotateKubernetesCA, Phase: clustersecrets.PhaseSwitch}
	done := func(ids ...string) []secrets.Outcome {
		var outs []secrets.Outcome
		for _, id := range ids {
			outs = append(outs, secrets.Outcome{ID: id, Kind: clustersecrets.RotateOSCA, Source: "spec", FinishedAt: time.Now()})
		}
		return outs
	}
	for _, c := range []struct {
		name    string
		cp      *controlplanev1.ChalkosControlPlane
		rec     secrets.Record
		rot     *clustersecrets.Rotation
		want    *rotationChoice
		foreign bool
	}{
		{name: "nothing asked", cp: withRotations()},
		{name: "the first entry", cp: withRotations(ca, os),
			want: &rotationChoice{id: "ca", kind: clustersecrets.RotateKubernetesCA, source: controlplanev1.RotationSourceSpec, proceed: rotation.ProceedSwitch, begin: true}},
		{name: "finished ids are skipped", cp: withRotations(ca, os), rec: secrets.Record{Outcomes: done("ca")},
			want: &rotationChoice{id: "os", kind: clustersecrets.RotateOSCA, source: controlplanev1.RotationSourceSpec, proceed: rotation.ProceedAccept, begin: true}},
		{name: "all finished", cp: withRotations(ca, os), rec: secrets.Record{Outcomes: done("os", "ca")}},
		{name: "the running one goes on with its entry's proceed", cp: withRotations(os, ca), rot: running,
			rec:  secrets.Record{Running: &secrets.Running{ID: "ca", Kind: clustersecrets.RotateKubernetesCA, Source: "spec"}},
			want: &rotationChoice{id: "ca", kind: clustersecrets.RotateKubernetesCA, source: controlplanev1.RotationSourceSpec, proceed: rotation.ProceedSwitch}},
		{name: "a removed entry goes on to its next pause", cp: withRotations(os), rot: running,
			rec:  secrets.Record{Running: &secrets.Running{ID: "ca", Kind: clustersecrets.RotateKubernetesCA, Source: "spec"}},
			want: &rotationChoice{id: "ca", kind: clustersecrets.RotateKubernetesCA, source: controlplanev1.RotationSourceSpec, proceed: rotation.ProceedAccept, removed: true}},
		{name: "a policy rotation runs to its finish", cp: withRotations(os), rot: running,
			rec:  secrets.Record{Running: &secrets.Running{ID: "auto-kubernetes-ca-20261129", Kind: clustersecrets.RotateKubernetesCA, Source: "policy"}},
			want: &rotationChoice{id: "auto-kubernetes-ca-20261129", kind: clustersecrets.RotateKubernetesCA, source: controlplanev1.RotationSourcePolicy, proceed: rotation.ProceedFinish}},
		{name: "a rotation the provider did not begin", cp: withRotations(ca), rot: running, foreign: true},
		{name: "a rotation of the running one's kind begun since", cp: withRotations(ca), foreign: true,
			rot: &clustersecrets.Rotation{Kind: clustersecrets.RotateKubernetesCA, Phase: clustersecrets.PhaseAccept, Begun: time.Unix(1700000000, 0)},
			rec: secrets.Record{Running: &secrets.Running{ID: "ca", Kind: clustersecrets.RotateKubernetesCA, Source: "spec", Begun: time.Unix(1600000000, 0)}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, foreign := chooseRotation(c.cp, c.rec, c.rot)
			if foreign != c.foreign {
				t.Errorf("foreign %v, want %v", foreign, c.foreign)
			}
			switch {
			case got == nil && c.want == nil:
			case got == nil || c.want == nil || *got != *c.want:
				t.Errorf("chose %+v, want %+v", got, c.want)
			}
		})
	}
}
