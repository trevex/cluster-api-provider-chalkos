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
	"slices"

	"github.com/trevex/chalkos/pkg/clustersecrets"
	"github.com/trevex/chalkos/pkg/sdk/rotation"

	controlplanev1 "github.com/trevex/cluster-api-provider-chalkos/controlplane/api/v1alpha1"
	"github.com/trevex/cluster-api-provider-chalkos/pkg/secrets"
)

// rotationChoice is the rotation a reconcile steps: its id, kind and source, how far it may go,
// and whether the step begins it.
type rotationChoice struct {
	id      string
	kind    clustersecrets.RotationKind
	source  controlplanev1.RotationSource
	proceed rotation.Proceed
	// begin is set for a rotation that does not run yet.
	begin bool
	// removed is set for a running rotation whose entry is gone from spec.rotations: it goes on to
	// its next pause and waits there, since a rotation cannot be stopped.
	removed bool
}

// chooseRotation picks the rotation to step. While the secrets record a rotation (running), it is
// the one rec's Running is, with its entry's proceed, accept when the entry is gone, and finish
// for the policy's; foreign is set when rec's Running is not running, as for a rotation chalkctl
// began or carried on under the same kind. Otherwise it is the first entry of spec.rotations whose
// id rec does not record as finished, to begin. nil when there is none.
func chooseRotation(cp *controlplanev1.ChalkosControlPlane, rec secrets.Record, running *clustersecrets.Rotation) (c *rotationChoice, foreign bool) {
	if running != nil {
		r := rec.Running
		if r == nil || !r.Is(running) {
			return nil, true
		}
		choice := &rotationChoice{id: r.ID, kind: r.Kind, source: controlplanev1.RotationSource(r.Source), proceed: rotation.ProceedFinish}
		if choice.source == controlplanev1.RotationSourceSpec {
			i := slices.IndexFunc(cp.Spec.Rotations, func(e controlplanev1.ChalkosControlPlaneRotation) bool { return e.ID == r.ID })
			if i < 0 {
				choice.proceed, choice.removed = rotation.ProceedAccept, true
			} else {
				choice.proceed = rotation.Proceed(cp.Spec.Rotations[i].Proceed)
			}
		}
		return choice, false
	}
	for _, e := range cp.Spec.Rotations {
		if rec.Finished(e.ID) {
			continue
		}
		return &rotationChoice{
			id: e.ID, kind: clustersecrets.RotationKind(e.Kind), source: controlplanev1.RotationSourceSpec,
			proceed: rotation.Proceed(e.Proceed), begin: true,
		}, false
	}
	return nil, false
}

// specIDs are the ids of spec.rotations, which trimming the record's outcomes keeps, so that an
// entry that finished never runs again while it stays in the list.
func specIDs(cp *controlplanev1.ChalkosControlPlane) []string {
	ids := make([]string, 0, len(cp.Spec.Rotations))
	for _, e := range cp.Spec.Rotations {
		ids = append(ids, e.ID)
	}
	return ids
}
