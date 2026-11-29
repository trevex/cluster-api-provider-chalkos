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
	"fmt"
	"slices"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/trevex/chalkos/pkg/clustersecrets"
	"github.com/trevex/chalkos/pkg/sdk"
	"github.com/trevex/chalkos/pkg/sdk/layers"
	"github.com/trevex/chalkos/pkg/sdk/rotation"

	controlplanev1 "github.com/trevex/cluster-api-provider-chalkos/controlplane/api/v1alpha1"
	"github.com/trevex/cluster-api-provider-chalkos/internal/machineutil"
	"github.com/trevex/cluster-api-provider-chalkos/pkg/secrets"
)

// reconcileExpiry reports when the CAs of sec expire, in status.certificates and the
// CertificatesExpiring condition, and returns when to look again: when the next CA enters its
// warning window or the rotation policy's.
func (r *ChalkosControlPlaneReconciler) reconcileExpiry(s *scope, sec clustersecrets.Secrets) (ctrl.Result, error) {
	now := r.clock().Now()
	list, err := sdk.Expiries(layers.All(), sec)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("the CAs' expiry: %w", err)
	}
	before := rotateBefore(s.cp)
	var next time.Duration
	ahead := func(at time.Time) {
		if d := at.Sub(now); d > 0 && (next == 0 || d < next) {
			next = d
		}
	}
	s.cp.Status.Certificates = nil
	var expiring []string
	for _, e := range list {
		s.cp.Status.Certificates = append(s.cp.Status.Certificates, controlplanev1.CertificateStatus{Name: e.Name, NotAfter: metav1.NewTime(e.NotAfter.Truncate(time.Second))})
		if e.Expiring(now) {
			expiring = append(expiring, fmt.Sprintf("the %s expires on %s, which the rotation %s replaces", e.Name, e.NotAfter.UTC().Format(time.DateOnly), e.Kind))
		} else {
			ahead(e.WarnAt)
		}
		if before > 0 {
			ahead(e.NotAfter.Add(-before))
		}
	}
	cond := metav1.Condition{Type: controlplanev1.CertificatesExpiringCondition, Status: metav1.ConditionFalse, Reason: controlplanev1.CertificatesNotExpiringReason}
	if len(expiring) > 0 {
		msg := strings.Join(expiring, "; ")
		cond.Status, cond.Reason, cond.Message = metav1.ConditionTrue, controlplanev1.CertificatesExpiringReason, machineutil.Truncate(strings.ToUpper(msg[:1])+msg[1:])
	}
	s.expiring = &cond
	return ctrl.Result{RequeueAfter: next}, nil
}

// rotateBefore is spec.rotationPolicy.rotateBeforeSeconds; zero without a rotation policy.
func rotateBefore(cp *controlplanev1.ChalkosControlPlane) time.Duration {
	if secs := cp.Spec.RotationPolicy.RotateBeforeSeconds; secs != nil {
		return time.Duration(*secs) * time.Second
	}
	return 0
}

// policyRotation is the rotation the rotation policy starts at now: of the kind of the CA of list
// that expires first among those due within rotateBeforeSeconds, with the id
// auto-<kind>-<YYYYMMDD of now in UTC> and proceed finish. A kind whose rotation of that id rec
// lists as finished is skipped, so a CA still due starts at most one rotation a day and the id
// never repeats a finished one's. list must be read from the secrets as stored, so that a CA a
// rotation just replaced is not due. nil without a policy or a CA due.
func policyRotation(cp *controlplanev1.ChalkosControlPlane, rec secrets.Record, list []sdk.Expiry, now time.Time) *rotationChoice {
	before := rotateBefore(cp)
	if before == 0 {
		return nil
	}
	list = slices.Clone(list)
	slices.SortStableFunc(list, func(a, b sdk.Expiry) int { return a.NotAfter.Compare(b.NotAfter) })
	for _, e := range list {
		if now.Before(e.NotAfter.Add(-before)) {
			continue
		}
		id := controlplanev1.PolicyRotationPrefix + string(e.Kind) + "-" + now.UTC().Format("20060102")
		if rec.Finished(id) {
			continue
		}
		return &rotationChoice{id: id, kind: e.Kind, source: controlplanev1.RotationSourcePolicy, proceed: rotation.ProceedFinish, begin: true}
	}
	return nil
}
