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
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/trevex/chalkos/pkg/clustersecrets"
	"github.com/trevex/chalkos/pkg/pki"
	"github.com/trevex/chalkos/pkg/sdk"
	"github.com/trevex/chalkos/pkg/sdk/layers"

	controlplanev1 "github.com/trevex/cluster-api-provider-chalkos/controlplane/api/v1alpha1"
	"github.com/trevex/cluster-api-provider-chalkos/pkg/secrets"
)

// shortLivedCAs gives the cluster, before its first reconcile, secrets whose etcd CA expires in
// etcd and whose node CA expires in nodeCA, as ones made long ago; zero keeps a new CA. The
// control plane keeps a Secret that exists.
func (e *env) shortLivedCAs(etcd, nodeCA time.Duration) clustersecrets.Secrets {
	e.t.Helper()
	now := e.clock.Now()
	s, err := clustersecrets.Generate(now)
	if err != nil {
		e.t.Fatal(err)
	}
	if etcd != 0 {
		if s.Kubernetes.EtcdCA, err = pki.NewCA("chalkos etcd CA", now.Add(etcd-pki.CAValidity)); err != nil {
			e.t.Fatal(err)
		}
	}
	if nodeCA != 0 {
		if s.NodeCA, err = pki.NewNodeCA(s.OSCA, now.Add(nodeCA-pki.NodeCAValidity)); err != nil {
			e.t.Fatal(err)
		}
	}
	data, err := s.Encode()
	if err != nil {
		e.t.Fatal(err)
	}
	e.create(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: secrets.Name(clusterName)},
		Data:       map[string][]byte{secrets.Key: data},
	})
	return s
}

// setRotateBefore sets the ChalkosControlPlane's spec.rotationPolicy.rotateBeforeSeconds.
func (e *env) setRotateBefore(d time.Duration) {
	e.t.Helper()
	cp := e.cp()
	cp.Spec.RotationPolicy.RotateBeforeSeconds = ptr.To(int32(d / time.Second))
	if err := testClient.Update(e.t.Context(), cp); err != nil {
		e.t.Fatal(err)
	}
}

// policyID is the id of the policy's rotation of the kind started at the fake clock's now.
func (e *env) policyID(kind clustersecrets.RotationKind) string {
	return controlplanev1.PolicyRotationPrefix + string(kind) + "-" + e.clock.Now().UTC().Format("20060102")
}

const day = 24 * time.Hour

// The status lists when each CA of the secrets expires, in the SDK's order, and
// CertificatesExpiring is false while none is within its warning window.
func TestCertificatesReported(t *testing.T) {
	e := newEnv(t, 1, true)
	e.rotating(1)
	cp := e.cp()
	want, err := sdk.Expiries(layers.All(), e.secrets())
	if err != nil {
		t.Fatal(err)
	}
	names := []string{"OS CA", "node CA", "Kubernetes CA", "front-proxy CA", "etcd CA", "kubelet serving CA"}
	if len(cp.Status.Certificates) != len(names) {
		t.Fatalf("certificates %+v, want %v", cp.Status.Certificates, names)
	}
	for i, c := range cp.Status.Certificates {
		if c.Name != names[i] || !c.NotAfter.Time.Equal(want[i].NotAfter.Truncate(time.Second)) {
			t.Errorf("certificate %d is %s until %s, want %s until %s", i, c.Name, c.NotAfter, names[i], want[i].NotAfter)
		}
	}
	wantConditionReason(t, cp, controlplanev1.CertificatesExpiringCondition, metav1.ConditionFalse, controlplanev1.CertificatesNotExpiringReason, "")
}

// A CA within its warning window sets CertificatesExpiring, naming the CA, its date and the
// rotation that replaces it; without a rotation policy, nothing rotates.
func TestCertificatesExpiring(t *testing.T) {
	e := newEnv(t, 1, true)
	s := e.shortLivedCAs(30*day, 0)
	e.rotating(1)
	cp := e.cp()
	exp, err := sdk.NewExpiry("etcd CA", clustersecrets.RotateKubernetesCA, s.Kubernetes.EtcdCA.Certificate, pki.CAWarning)
	if err != nil {
		t.Fatal(err)
	}
	wantConditionReason(t, cp, controlplanev1.CertificatesExpiringCondition, metav1.ConditionTrue, controlplanev1.CertificatesExpiringReason,
		"The etcd CA expires on "+exp.NotAfter.UTC().Format(time.DateOnly)+", which the rotation kubernetes-ca replaces")
	if e.secrets().Rotation != nil || cp.Status.Rotation != nil {
		t.Error("a rotation began without a rotation policy")
	}
}

// With a rotation policy, a CA due within rotateBeforeSeconds starts a rotation of its kind, of the
// id auto-<kind>-<date> and with proceed finish, which runs to its end. The CA it made is not due,
// so none starts again, that day or the next.
func TestPolicyRotation(t *testing.T) {
	e := newEnv(t, 1, true)
	e.shortLivedCAs(30*day, 0)
	e.setRotateBefore(60 * day)
	e.rotating(1)
	id := e.policyID(clustersecrets.RotateKubernetesCA)
	cp := e.rotateUntil("the policy's rotation", func(cp *controlplanev1.ChalkosControlPlane) bool { return cp.Status.Rotation != nil })
	if r := cp.Status.Rotation; r.ID != id || r.Source != controlplanev1.RotationSourcePolicy || r.Kind != controlplanev1.RotateKubernetesCA {
		t.Fatalf("status.rotation %+v, want the policy's %s", r, id)
	}
	cp = e.rotateUntil("end of the policy's rotation", finished(id))
	wantConditionReason(t, cp, controlplanev1.CertificatesExpiringCondition, metav1.ConditionFalse, controlplanev1.CertificatesNotExpiringReason, "")
	for _, when := range []string{"after the end", "the next day"} {
		if when == "the next day" {
			e.clock.Step(day)
		}
		e.mustReconcile()
		if e.secrets().Rotation != nil || len(e.cp().Status.Rotations) != 1 {
			t.Errorf("%s, the policy began another rotation: %+v", when, e.cp().Status.Rotation)
		}
	}
}

// Two kinds due at once rotate one at a time, the CA that expires first first, though the SDK
// lists the node CA before the etcd CA, and nothing after.
func TestPolicyRotatesOneKindAtATime(t *testing.T) {
	e := newEnv(t, 1, true)
	e.shortLivedCAs(10*day, 20*day)
	e.setRotateBefore(60 * day)
	e.rotating(1)
	kubeID, nodeID := e.policyID(clustersecrets.RotateKubernetesCA), e.policyID(clustersecrets.RotateNodeCA)
	cp := e.rotateUntil("end of the Kubernetes CAs' rotation", finished(kubeID))
	if len(cp.Status.Rotations) != 1 {
		t.Fatalf("status.rotations %+v, want the Kubernetes CAs' alone first", cp.Status.Rotations)
	}
	e.rotateUntil("end of the node CA's rotation", finished(nodeID))
	e.mustReconcile()
	if cp := e.cp(); e.secrets().Rotation != nil || len(cp.Status.Rotations) != 2 || cp.Status.Rotations[0].ID != kubeID {
		t.Errorf("status.rotations %+v, rotation %+v, want %s then %s and no other", cp.Status.Rotations, cp.Status.Rotation, kubeID, nodeID)
	}
}

// A spec entry that waits to run goes before the policy.
func TestPolicyWaitsForSpecEntries(t *testing.T) {
	e := newEnv(t, 1, true)
	e.shortLivedCAs(30*day, 0)
	e.setRotateBefore(60 * day)
	e.setRotations(ncRotation)
	e.rotating(1)
	e.rotateUntil("end of the spec's rotation", finished("nc"))
	if rs := e.cp().Status.Rotations; len(rs) != 1 || strings.HasPrefix(rs[0].ID, controlplanev1.PolicyRotationPrefix) {
		t.Fatalf("status.rotations %+v, want the spec's nc first", rs)
	}
	e.rotateUntil("end of the policy's rotation", finished(e.policyID(clustersecrets.RotateKubernetesCA)))
}

// policyRotation picks the CA due that expires first, skips a kind whose rotation of today
// finished, and starts nothing without the policy or a CA due.
func TestPolicyRotationChoice(t *testing.T) {
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	list := []sdk.Expiry{
		{Name: "OS CA", Kind: clustersecrets.RotateOSCA, NotAfter: now.Add(400 * day)},
		{Name: "node CA", Kind: clustersecrets.RotateNodeCA, NotAfter: now.Add(20 * day)},
		{Name: "etcd CA", Kind: clustersecrets.RotateKubernetesCA, NotAfter: now.Add(10 * day)},
	}
	cp := &controlplanev1.ChalkosControlPlane{}
	if c := policyRotation(cp, secrets.Record{}, list, now); c != nil {
		t.Errorf("chose %+v without a policy", c)
	}
	cp.Spec.RotationPolicy.RotateBeforeSeconds = ptr.To[int32](30 * 24 * 3600)
	c := policyRotation(cp, secrets.Record{}, list, now)
	if c == nil || c.id != "auto-kubernetes-ca-20261129" || c.kind != clustersecrets.RotateKubernetesCA || c.proceed != "finish" || !c.begin || c.source != controlplanev1.RotationSourcePolicy {
		t.Fatalf("chose %+v, want the Kubernetes CAs today", c)
	}
	done := secrets.Record{Outcomes: []secrets.Outcome{{ID: "auto-kubernetes-ca-20261129", Kind: clustersecrets.RotateKubernetesCA, Source: "policy"}}}
	if c := policyRotation(cp, done, list, now); c == nil || c.id != "auto-node-ca-20261129" {
		t.Errorf("chose %+v after today's Kubernetes CAs, want the node CA", c)
	}
	if c := policyRotation(cp, done, list, now.Add(day)); c == nil || c.id != "auto-kubernetes-ca-20261130" {
		t.Errorf("chose %+v the next day, want the Kubernetes CAs again", c)
	}
	if c := policyRotation(cp, secrets.Record{}, list, now.Add(-30*day)); c != nil {
		t.Errorf("chose %+v before any CA is due", c)
	}
}
