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
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/cluster-api/util/test/builder"

	kubernetesv1 "github.com/trevex/chalkos/pkg/api/kubernetes/v1"
	"github.com/trevex/chalkos/pkg/clustersecrets"
	"github.com/trevex/chalkos/pkg/pki"
	"github.com/trevex/chalkos/pkg/sdk/sdktest"

	bootstrapv1 "github.com/trevex/cluster-api-provider-chalkos/bootstrap/api/v1alpha1"
	controlplanev1 "github.com/trevex/cluster-api-provider-chalkos/controlplane/api/v1alpha1"
	"github.com/trevex/cluster-api-provider-chalkos/pkg/node"
	"github.com/trevex/cluster-api-provider-chalkos/pkg/node/nodetest"
)

// renewalWorker creates the installed worker Machine name of the Cluster, served by the fake at
// addr, whose node certificate expires at notAfter, with its ChalkosConfig of the pool files.
func (e *env) renewalWorker(name, addr string, notAfter time.Time, files ...runtime.RawExtension) {
	e.t.Helper()
	labels := map[string]string{clusterv1.ClusterNameLabel: clusterName}
	e.create(&bootstrapv1.ChalkosConfig{
		ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: name, Labels: labels},
		Spec:       bootstrapv1.ChalkosConfigSpec{Image: image, Files: files},
	})
	m := &clusterv1.Machine{
		ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: name, Labels: labels},
		Spec: clusterv1.MachineSpec{
			ClusterName: clusterName, Version: version,
			Bootstrap: clusterv1.Bootstrap{ConfigRef: clusterv1.ContractVersionedObjectReference{
				APIGroup: bootstrapv1.GroupVersion.Group, Kind: "ChalkosConfig", Name: name,
			}},
			InfrastructureRef: clusterv1.ContractVersionedObjectReference{
				APIGroup: builder.InfrastructureGroupVersion.Group, Kind: builder.GenericInfrastructureMachineKind, Name: name,
			},
		},
	}
	e.create(m)
	e.provision(*m, addr, kubernetesv1.Phase_PHASE_JOINED)
	e.expiresAt(addr, notAfter)
}

// restart replaces the reconciler, as a restart of the controller does, so the next pass looks at
// the workers' node certificates at once.
func (e *env) restart() { e.r = e.reconciler() }

// expiresAt makes the node certificate of the machine at addr expire at notAfter.
func (e *env) expiresAt(addr string, notAfter time.Time) {
	e.fake.Update(addr, func(n *nodetest.Node) { n.NodeCertificateExpiry = notAfter })
}

// delivered are the node certificates delivered to the machine at addr.
func (e *env) delivered(addr string) []pki.CertKey {
	n, _ := e.fake.Node(addr)
	return n.NodeCertificates
}

// wantRenewed fails the test unless the machine at addr got exactly n node certificates, the last
// one of the node CA of s, for the node name, valid now.
func (e *env) wantRenewed(addr, name string, n int, s clustersecrets.Secrets) {
	e.t.Helper()
	got := e.delivered(addr)
	if len(got) != n {
		e.t.Fatalf("%s got %d node certificates, want %d", name, len(got), n)
	}
	if n == 0 {
		return
	}
	cert := got[n-1]
	cred, err := pki.VerifyNode(cert.Certificate, cert.Key, s.OSCABundle(), e.clock.Now())
	if err != nil {
		e.t.Fatalf("the node certificate of %s: %v", name, err)
	}
	if cn := cred.Leaf.Subject.CommonName; cn != name {
		e.t.Errorf("the node certificate of %s is for %s", name, cn)
	}
	issuer, err := pki.ParseCertificate([]byte(s.NodeCA.Certificate))
	if err != nil {
		e.t.Fatal(err)
	}
	if err := cred.Leaf.CheckSignatureFrom(issuer); err != nil {
		e.t.Errorf("the node certificate of %s is not of the node CA: %v", name, err)
	}
}

// wantRenewedCondition fails the test unless NodeCertificatesRenewed has the status and its
// message holds text.
func (e *env) wantRenewedCondition(status metav1.ConditionStatus, text string) {
	e.t.Helper()
	c := conditions.Get(e.cp(), controlplanev1.NodeCertificatesRenewedCondition)
	if c == nil || c.Status != status || !strings.Contains(c.Message, text) {
		e.t.Fatalf("NodeCertificatesRenewed = %+v, want %s with %q", c, status, text)
	}
}

// A worker past two thirds of its node certificate's lifetime gets a new certificate from the node
// CA; one not due yet and the control plane, which renews its own, get none. The controller looks
// again within renewalCheck and reads nothing before then.
func TestRenewalRenewsADueWorker(t *testing.T) {
	e := newEnv(t, 1, true)
	rec := events.NewFakeRecorder(20)
	e.r.Recorder = rec
	_, addrs := e.controlPlanes(1)
	s := e.secrets()
	now := e.clock.Now()
	for _, addr := range addrs {
		e.expiresAt(addr, now.Add(30*day))
	}
	e.renewalWorker("w1", "10.0.1.1", now.Add(30*day))
	e.renewalWorker("w2", "10.0.1.2", now.Add(300*day))
	e.restart()
	e.r.Recorder = rec

	res := e.mustReconcile()
	e.wantRenewed("10.0.1.1", "w1", 1, s)
	e.wantRenewed("10.0.1.2", "w2", 0, s)
	for name, addr := range addrs {
		e.wantRenewed(addr, name, 0, s)
	}
	e.wantRenewedCondition(metav1.ConditionTrue, "")
	if res.RequeueAfter <= 0 || res.RequeueAfter > renewalCheck {
		t.Errorf("RequeueAfter = %v, want at most %v", res.RequeueAfter, renewalCheck)
	}
	if ev := nextEvent(rec); !strings.Contains(ev, "NodeCertificateRenewed") || !strings.Contains(ev, "w1") {
		t.Errorf("event %q, want the renewal of w1", ev)
	}

	// A worker that stops answering is no failed renewal: MachineHealthCheck watches it, and the
	// next check reads it again.
	e.fake.Update("10.0.1.2", func(n *nodetest.Node) { n.Err = nodetest.Unreachable("10.0.1.2") })
	e.clock.Step(renewalCheck)
	e.mustReconcile()
	if next := e.r.nextRenewal(e.cluster().UID).Sub(e.clock.Now()); next <= renewalRetry || next > renewalCheck {
		t.Errorf("next look in %v with an unreachable worker, want the next check", next)
	}
	e.wantRenewedCondition(metav1.ConditionTrue, "")
	e.fake.Update("10.0.1.2", func(n *nodetest.Node) { n.Err = nil; n.NodeCertificateExpiry = e.clock.Now().Add(30 * day) })
	e.mustReconcile()
	e.wantRenewed("10.0.1.2", "w2", 0, s)
	e.clock.Step(renewalCheck)
	e.mustReconcile()
	e.wantRenewed("10.0.1.2", "w2", 1, s)
	e.wantRenewed("10.0.1.1", "w1", 1, s)
}

// A worker whose certificate expired refuses the connection, which is a failure that names chalkctl
// node renew; one that does not answer is unreachable.
func TestRenewalTellsAnExpiredWorkerFromAnUnreachableOne(t *testing.T) {
	past := time.Now().Add(-2 * pki.LeafValidity)
	s, err := clustersecrets.Generate(past)
	if err != nil {
		t.Fatal(err)
	}
	expired, err := pki.IssueNode(s.NodeCA, pki.NodeNames{CommonName: "w1", DNSNames: []string{"w1"}}, past)
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair([]byte(expired.Certificate), []byte(expired.Key))
	if err != nil {
		t.Fatal(err)
	}
	addr := sdktest.ServeTLS(t, http.NotFoundHandler(), &tls.Config{Certificates: []tls.Certificate{pair}, NextProtos: []string{"h2"}})
	_, err = node.New().NodeCertificateExpiry(t.Context(), addr, s, "w1")
	if err == nil || unreachable(err) {
		t.Fatalf("an expired worker: %v, want a refusal", err)
	}
	if msg := refusal("w1", err); msg != "its node certificate expired; renew it with chalkctl node renew w1" || strings.Contains(msg, "unreachable") {
		t.Errorf("refusal %q, want the fixed phrase that names chalkctl node renew", msg)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if _, err := node.New().NodeCertificateExpiry(ctx, "127.0.0.1:1", s, "w1"); !unreachable(err) {
		t.Errorf("a worker that does not answer: %v, want unreachable", err)
	}
}

// A worker falls due between looks: the controller looks again at the time it falls due.
func TestRenewalLooksWhenAWorkerFallsDue(t *testing.T) {
	e := newEnv(t, 1, true)
	e.controlPlanes(1)
	s := e.secrets()
	now := e.clock.Now()
	due := 10 * time.Minute
	e.renewalWorker("w1", "10.0.1.1", now.Add(pki.LeafValidity/3+renewalLead+due))
	e.restart()
	if res := e.mustReconcile(); res.RequeueAfter <= 0 || res.RequeueAfter > due {
		t.Errorf("RequeueAfter = %v, want at most %v", res.RequeueAfter, due)
	}
	e.wantRenewed("10.0.1.1", "w1", 0, s)
	e.clock.Step(due)
	e.mustReconcile()
	e.wantRenewed("10.0.1.1", "w1", 1, s)
}

// No worker is renewed while a rotation of the node CA runs, whose refresh hands the nodes their
// certificates; once it is gone, the due worker is renewed.
func TestRenewalWaitsForANodeCARotation(t *testing.T) {
	for _, kind := range []clustersecrets.RotationKind{clustersecrets.RotateOSCA, clustersecrets.RotateNodeCA} {
		t.Run(string(kind), func(t *testing.T) {
			e := newEnv(t, 1, true)
			e.controlPlanes(1)
			s := e.secrets()
			e.renewalWorker("w1", "10.0.1.1", e.clock.Now().Add(30*day))
			s.Rotation = &clustersecrets.Rotation{Kind: kind, Phase: clustersecrets.PhaseFinish, Begun: e.clock.Now()}
			e.writeSecrets(s)
			e.restart()
			e.mustReconcile()
			e.wantRenewed("10.0.1.1", "w1", 0, s)
			s.Rotation = nil
			e.writeSecrets(s)
			e.mustReconcile()
			e.wantRenewed("10.0.1.1", "w1", 1, s)
		})
	}
}

// A worker the control plane lists as revoked is not renewed, nor one whose revocation the secrets
// record as not refreshed; the others are.
func TestRenewalSkipsRevokedWorkers(t *testing.T) {
	e := newEnv(t, 1, true)
	_, addrs := e.controlPlanes(1)
	s := e.secrets()
	for _, addr := range addrs {
		e.fake.Update(addr, func(n *nodetest.Node) {
			n.Status.RevokedNodes = []*kubernetesv1.RevokedNode{{Name: "w1"}}
		})
	}
	s.Unrefreshed = []clustersecrets.Unrefreshed{{Layer: "kubernetes", Node: "w3"}}
	e.writeSecrets(s)
	for i, name := range []string{"w1", "w2", "w3"} {
		e.renewalWorker(name, fmt.Sprintf("10.0.1.%d", i+1), e.clock.Now().Add(30*day))
	}
	e.restart()
	e.mustReconcile()
	e.wantRenewed("10.0.1.1", "w1", 0, s)
	e.wantRenewed("10.0.1.2", "w2", 1, s)
	e.wantRenewed("10.0.1.3", "w3", 0, s)
	e.wantRenewedCondition(metav1.ConditionTrue, "")
}

// While no control plane says which workers are revoked, no due worker is renewed, and the
// condition says why.
func TestRenewalWithoutTheRevokedNodes(t *testing.T) {
	e := newEnv(t, 1, true)
	_, addrs := e.controlPlanes(1)
	s := e.secrets()
	for _, addr := range addrs {
		e.fake.Update(addr, func(n *nodetest.Node) { n.Status.RevokedNodesError = "the ConfigMap cannot be read" })
	}
	e.renewalWorker("w1", "10.0.1.1", e.clock.Now().Add(30*day))
	e.restart()
	e.mustReconcile()
	e.wantRenewed("10.0.1.1", "w1", 0, s)
	e.wantRenewedCondition(metav1.ConditionFalse, "w1: cannot tell whether it is revoked")
}

// A worker whose renewal fails is reported, and the others are renewed; the controller tries again
// after renewalRetry, and the condition clears once the renewal succeeds.
func TestRenewalReportsAFailingWorker(t *testing.T) {
	e := newEnv(t, 1, true)
	rec := events.NewFakeRecorder(20)
	e.r.Recorder = rec
	e.controlPlanes(1)
	s := e.secrets()
	e.renewalWorker("w1", "10.0.1.1", e.clock.Now().Add(30*day))
	e.renewalWorker("w2", "10.0.1.2", e.clock.Now().Add(30*day))
	e.fake.Update("10.0.1.1", func(n *nodetest.Node) {
		n.DeliverNodeCertificate = func(pki.CertKey) error { return errors.New("the node refuses the certificate") }
	})
	e.restart()
	e.r.Recorder = rec
	res := e.mustReconcile()
	e.wantRenewed("10.0.1.1", "w1", 0, s)
	e.wantRenewed("10.0.1.2", "w2", 1, s)
	e.wantRenewedCondition(metav1.ConditionFalse, "w1: the node refuses the certificate")
	if res.RequeueAfter <= 0 || res.RequeueAfter > renewalRetry {
		t.Errorf("RequeueAfter = %v, want at most %v", res.RequeueAfter, renewalRetry)
	}
	var warned bool
	for ev := nextEvent(rec); ev != ""; ev = nextEvent(rec) {
		warned = warned || strings.Contains(ev, "NodeCertificateRenewalFailed") && strings.Contains(ev, "w1")
	}
	if !warned {
		t.Error("no Warning event names the failing worker")
	}

	e.fake.Update("10.0.1.1", func(n *nodetest.Node) { n.DeliverNodeCertificate = nil })
	e.clock.Step(renewalRetry)
	e.mustReconcile()
	e.wantRenewed("10.0.1.1", "w1", 1, s)
	e.wantRenewed("10.0.1.2", "w2", 1, s)
	e.wantRenewedCondition(metav1.ConditionTrue, "")
}

// A node CA that expires before a new certificate would outlast the current one renews nothing.
// That is no failure: the condition notes it, a Warning event reports it once, and the controller
// looks again at the next check, not after renewalRetry.
func TestRenewalUnderAnExpiringNodeCA(t *testing.T) {
	e := newEnv(t, 1, true)
	rec := events.NewFakeRecorder(20)
	s := e.shortLivedCAs(0, 20*day)
	e.controlPlanes(1)
	caCert, err := pki.ParseCertificate([]byte(s.NodeCA.Certificate))
	if err != nil {
		t.Fatal(err)
	}
	e.renewalWorker("w1", "10.0.1.1", caCert.NotAfter)
	e.restart()
	e.r.Recorder = rec
	e.mustReconcile()
	e.wantRenewed("10.0.1.1", "w1", 0, s)
	e.wantRenewedCondition(metav1.ConditionTrue, "worker w1 are not renewed; rotate the node CA")
	if next := e.r.nextRenewal(e.cluster().UID).Sub(e.clock.Now()); next != renewalCheck {
		t.Errorf("next look in %v, want %v", next, renewalCheck)
	}
	if ev := nextEvent(rec); !strings.Contains(ev, "NodeCertificateNotRenewable") || !strings.Contains(ev, "w1") {
		t.Errorf("event %q, want w1 reported", ev)
	}
	e.clock.Step(renewalCheck)
	e.mustReconcile()
	for ev := nextEvent(rec); ev != ""; ev = nextEvent(rec) {
		if strings.Contains(ev, "NodeCertificateNotRenewable") {
			t.Errorf("w1 reported again: %q", ev)
		}
	}
	e.wantRenewedCondition(metav1.ConditionTrue, "rotate the node CA")
}

// Between looks a pass reads no worker's certificate.
func TestRenewalIdlePassReadsNothing(t *testing.T) {
	e := newEnv(t, 1, true)
	e.controlPlanes(1)
	e.renewalWorker("w1", "10.0.1.1", e.clock.Now().Add(300*day))
	e.restart()
	e.mustReconcile()
	if n := e.fake.ExpiryReads(); n != 1 {
		t.Fatalf("%d reads in the look, want 1", n)
	}
	e.clock.Step(renewalCheck - time.Minute)
	e.mustReconcile()
	e.mustReconcile()
	if n := e.fake.ExpiryReads(); n != 1 {
		t.Errorf("%d reads after two idle passes, want still 1", n)
	}
}

// A pass that took another step, here the creation of a Machine, renews nothing; the next pass does.
func TestRenewalSkipsASteppedPass(t *testing.T) {
	e := newEnv(t, 1, true)
	e.controlPlanes(1)
	s := e.secrets()
	e.renewalWorker("w1", "10.0.1.1", e.clock.Now().Add(30*day))
	e.restart()
	reads := e.fake.ExpiryReads()
	e.setReplicas(3)
	e.mustReconcile()
	e.wantMachines(2)
	if n := e.fake.ExpiryReads(); n != reads {
		t.Errorf("%d reads in the pass that created a Machine, want none", n-reads)
	}
	e.wantRenewed("10.0.1.1", "w1", 0, s)
	e.mustReconcile()
	e.wantRenewed("10.0.1.1", "w1", 1, s)
}

// A worker whose documents cannot be built is named as a failed renewal, and the other workers
// are still renewed; a rotation holds on such a worker instead (TestRotationDocumentsError).
func TestRenewalGoesOnPastAWorkerWithoutDocuments(t *testing.T) {
	e := newEnv(t, 1, true)
	e.controlPlanes(1)
	s := e.secrets()
	// A pool's files may not hold a Cluster document.
	e.renewalWorker("w1", "10.0.1.1", e.clock.Now().Add(30*day), clusterFile("other.local"))
	e.renewalWorker("w2", "10.0.1.2", e.clock.Now().Add(30*day))
	e.restart()
	e.mustReconcile()
	e.wantRenewed("10.0.1.1", "w1", 0, s)
	e.wantRenewed("10.0.1.2", "w2", 1, s)
	e.wantRenewedCondition(metav1.ConditionFalse, "w1: its documents cannot be built: ")
	before := conditions.Get(e.cp(), controlplanev1.NodeCertificatesRenewedCondition).Message
	e.clock.Step(renewalRetry)
	e.mustReconcile()
	if after := conditions.Get(e.cp(), controlplanev1.NodeCertificatesRenewedCondition).Message; after != before {
		t.Errorf("the message changed from %q to %q", before, after)
	}
}
