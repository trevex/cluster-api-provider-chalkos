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
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/cluster-api/util/test/builder"

	kubernetesv1 "github.com/trevex/chalkos/pkg/api/kubernetes/v1"
	"github.com/trevex/chalkos/pkg/clustersecrets"
	k8s "github.com/trevex/chalkos/pkg/kubernetes"
	kpki "github.com/trevex/chalkos/pkg/kubernetes/pki"
	"github.com/trevex/chalkos/pkg/pki"
	"github.com/trevex/chalkos/pkg/sdk"
	"github.com/trevex/chalkos/pkg/sdk/layers/kubernetes/kuberotationtest"
	"github.com/trevex/chalkos/pkg/sdk/rotation"

	bootstrapv1 "github.com/trevex/cluster-api-provider-chalkos/bootstrap/api/v1alpha1"
	controlplanev1 "github.com/trevex/cluster-api-provider-chalkos/controlplane/api/v1alpha1"
	"github.com/trevex/cluster-api-provider-chalkos/pkg/secrets"
)

// fleet serves the nodes of the rotation tests as kuberotationtest's fake chalkd nodes, one
// Cluster of one node per Machine, at the address the Machine reports.
type fleet struct {
	e     *env
	nodes map[string]*kuberotationtest.Cluster
	addrs map[string]string
}

// serve serves the node name of the Kubernetes kind, installed with the secrets s, and returns
// its address.
func (f *fleet) serve(name, kind string, s clustersecrets.Secrets) string {
	c := kuberotationtest.New(f.e.t, s, []kuberotationtest.Spec{{Name: name, Kind: kind}})
	f.nodes[name], f.addrs[name] = c, c.Addrs[name]
	return c.Addrs[name]
}

// node is the fake chalkd node of the Machine name.
func (f *fleet) node(name string) *kuberotationtest.Node { return f.nodes[name].Nodes[name] }

// share is the Kubernetes share the node of the Machine name holds.
func (f *fleet) share(name string) kpki.Share {
	n := f.node(name)
	n.Mu.Lock()
	defer n.Mu.Unlock()
	return *n.Share
}

// down makes the node of the Machine name refuse every call, or answer again.
func (f *fleet) down(name string, down bool) {
	n := f.node(name)
	n.Mu.Lock()
	defer n.Mu.Unlock()
	n.Down = down
}

// worker creates the worker Machine name of the Cluster with its ChalkosConfig of the pool files,
// installed with the secrets s and served by the fleet.
func (f *fleet) worker(name string, s clustersecrets.Secrets, files ...runtime.RawExtension) clusterv1.Machine {
	e := f.e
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
	e.provision(*m, f.serve(name, k8s.KindWorker, s), kubernetesv1.Phase_PHASE_JOINED)
	return *m
}

// rotating brings the control plane to n joined Machines served by a fleet, as controlPlanes does,
// and returns the fleet and those Machines, oldest first. With more replicas, the Machine the last
// pass created is not among them.
func (e *env) rotating(n int) (*fleet, []clusterv1.Machine) {
	e.t.Helper()
	f := &fleet{e: e, nodes: map[string]*kuberotationtest.Cluster{}, addrs: map[string]string{}}
	e.mustReconcile()
	first := e.wantMachines(1)[0]
	addr := f.serve(first.Name, k8s.KindControlPlane, e.secrets())
	e.provision(first, addr, kubernetesv1.Phase_PHASE_WAITING)
	e.bootstrapsTo(addr)
	e.mustReconcile()
	e.setNodeRef(first.Name, true)
	for i := 0; len(f.addrs) < n; i++ {
		if i > 3*n {
			e.t.Fatalf("%d of %d control planes", len(f.addrs), n)
		}
		var next *clusterv1.Machine
		for _, m := range e.machines() {
			if _, ok := f.addrs[m.Name]; !ok {
				next = &m
				break
			}
		}
		if next == nil {
			e.mustReconcile()
			continue
		}
		e.provision(*next, f.serve(next.Name, k8s.KindControlPlane, e.secrets()), kubernetesv1.Phase_PHASE_BOOTSTRAPPED)
	}
	e.mustReconcile()
	var ms []clusterv1.Machine
	for _, m := range e.machines() {
		if _, ok := f.addrs[m.Name]; ok {
			ms = append(ms, m)
		}
	}
	ms = sorted(ms)
	e.setMembers(ms, f.addrs)
	return f, ms
}

// secrets are the cluster's secrets as the Secret holds them.
func (e *env) secrets() clustersecrets.Secrets {
	e.t.Helper()
	s, ok, err := secrets.Get(e.t.Context(), testClient, client.ObjectKey{Namespace: e.ns, Name: clusterName})
	if err != nil || !ok {
		e.t.Fatalf("the cluster's secrets: %v, %v", ok, err)
	}
	return s
}

// secretsSecret is the cluster's secrets Secret.
func (e *env) secretsSecret() *corev1.Secret {
	e.t.Helper()
	var s corev1.Secret
	if err := testClient.Get(e.t.Context(), client.ObjectKey{Namespace: e.ns, Name: secrets.Name(clusterName)}, &s); err != nil {
		e.t.Fatal(err)
	}
	return &s
}

// writeSecrets stores s in the cluster's secrets Secret, as a client other than the provider does.
func (e *env) writeSecrets(s clustersecrets.Secrets) {
	e.t.Helper()
	sec := e.secretsSecret()
	data, err := s.Encode()
	if err != nil {
		e.t.Fatal(err)
	}
	sec.Data[secrets.Key] = data
	if err := testClient.Update(e.t.Context(), sec); err != nil {
		e.t.Fatal(err)
	}
}

// record is the provider's record of rotations in the secrets Secret.
func (e *env) record() secrets.Record {
	e.t.Helper()
	rec, err := secrets.RecordOf(e.secretsSecret())
	if err != nil {
		e.t.Fatal(err)
	}
	return rec
}

// setRotations sets the ChalkosControlPlane's spec.rotations.
func (e *env) setRotations(rs ...controlplanev1.ChalkosControlPlaneRotation) {
	e.t.Helper()
	cp := e.cp()
	cp.Spec.Rotations = rs
	if err := testClient.Update(e.t.Context(), cp); err != nil {
		e.t.Fatal(err)
	}
}

// installing marks the ChalkosConfig name as its controller does while the install runs.
func (e *env) installing(name string) {
	e.notInstalled(name, bootstrapv1.InstallRunningReason, "The machine is installing")
}

// notInstalled marks the ChalkosConfig name not installed, with the reason and message.
func (e *env) notInstalled(name, reason, message string) {
	e.t.Helper()
	cfg := e.config(name)
	for _, typ := range []string{bootstrapv1.ReadyCondition, bootstrapv1.InstalledCondition} {
		conditions.Set(cfg, metav1.Condition{Type: typ, Status: metav1.ConditionFalse, Reason: reason, Message: message})
	}
	cfg.Status.Installed = nil
	if err := testClient.Status().Update(e.t.Context(), cfg); err != nil {
		e.t.Fatal(err)
	}
}

// rotateUntil reconciles until done holds for the ChalkosControlPlane, in at most 200 passes, and
// returns it.
func (e *env) rotateUntil(what string, done func(*controlplanev1.ChalkosControlPlane) bool) *controlplanev1.ChalkosControlPlane {
	e.t.Helper()
	for range 200 {
		e.mustReconcile()
		if cp := e.cp(); done(cp) {
			return cp
		}
	}
	cp := e.cp()
	e.t.Fatalf("no %s after 200 passes: Rotating %+v, rotation %+v", what, conditions.Get(cp, controlplanev1.RotatingCondition), cp.Status.Rotation)
	return nil
}

// rotatingReason tells whether the Rotating condition has the reason.
func rotatingReason(reason string) func(*controlplanev1.ChalkosControlPlane) bool {
	return func(cp *controlplanev1.ChalkosControlPlane) bool {
		c := conditions.Get(cp, controlplanev1.RotatingCondition)
		return c != nil && c.Reason == reason
	}
}

// finished tells whether status.rotations records the id.
func finished(id string) func(*controlplanev1.ChalkosControlPlane) bool {
	return func(cp *controlplanev1.ChalkosControlPlane) bool {
		for _, o := range cp.Status.Rotations {
			if o.ID == id {
				return true
			}
		}
		return false
	}
}

// wantNoRotationWrite checks, as wantNoWrite does, that a pass writes neither the
// ChalkosControlPlane nor its Machines, nor the secrets Secret.
func (e *env) wantNoRotationWrite() {
	e.t.Helper()
	before := e.secretsSecret().ResourceVersion
	e.wantNoWrite()
	if e.secretsSecret().ResourceVersion != before {
		e.t.Error("a waiting pass wrote the secrets Secret")
	}
}

var (
	caRotation = controlplanev1.ChalkosControlPlaneRotation{ID: "ca", Kind: controlplanev1.RotateKubernetesCA, Proceed: controlplanev1.ProceedFinish}
	ncRotation = controlplanev1.ChalkosControlPlaneRotation{ID: "nc", Kind: controlplanev1.RotateNodeCA, Proceed: controlplanev1.ProceedFinish}
)

// A rotation of the Kubernetes CAs with proceed finish runs on the control plane and the worker to
// its end; the record and status.rotations keep its outcome, and it does not run again.
func TestRotationRunsToTheEnd(t *testing.T) {
	e := newEnv(t, 1, true)
	f, _ := e.rotating(1)
	w := f.worker("w1", e.secrets())
	old := e.secrets()
	e.setRotations(caRotation)
	e.mustReconcile()
	r := e.cp().Status.Rotation
	if r == nil || r.ID != "ca" || r.Kind != controlplanev1.RotateKubernetesCA || r.Phase != controlplanev1.RotationPhaseAccept || r.Source != controlplanev1.RotationSourceSpec || r.StartedAt.IsZero() {
		t.Fatalf("status.rotation after the first pass %+v", r)
	}
	if rec := e.record(); rec.Running == nil || rec.Running.ID != "ca" {
		t.Fatalf("record %+v, want ca running", rec)
	}
	cp := e.rotateUntil("end of the rotation", finished("ca"))
	if cp.Status.Rotation != nil {
		t.Errorf("status.rotation %+v after the end", cp.Status.Rotation)
	}
	wantConditionReason(t, cp, controlplanev1.RotatingCondition, metav1.ConditionFalse, controlplanev1.NotRotatingReason, "")
	sec := e.secrets()
	if sec.Rotation != nil || sec.Kubernetes.CA.Certificate == old.Kubernetes.CA.Certificate || len(sec.Kubernetes.Accepted.CA) != 0 {
		t.Fatalf("secrets after the end: rotation %v, CA replaced %v, accepted %d", sec.Rotation, sec.Kubernetes.CA.Certificate != old.Kubernetes.CA.Certificate, len(sec.Kubernetes.Accepted.CA))
	}
	if b := f.share(w.Name).CABundle(); !strings.Contains(b, sec.Kubernetes.CA.Certificate) || strings.Contains(b, old.Kubernetes.CA.Certificate) {
		t.Error("the worker does not trust the new Kubernetes CA alone")
	}
	if rec := e.record(); rec.Running != nil || !rec.Finished("ca") {
		t.Errorf("record %+v after the end", rec)
	}
	e.mustReconcile()
	if e.secrets().Rotation != nil {
		t.Error("a finished rotation began again")
	}
}

// A finished rotation never runs again, also once the status that recorded it is lost: the secrets
// Secret's record restores status.rotations.
func TestRotationRecordOutlivesTheStatus(t *testing.T) {
	e := newEnv(t, 1, true)
	e.rotating(1)
	e.setRotations(ncRotation)
	e.rotateUntil("end of the rotation", finished("nc"))
	cp := e.cp()
	cp.Status.Rotations = nil
	if err := testClient.Status().Update(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	e.mustReconcile()
	if e.secrets().Rotation != nil {
		t.Fatal("the rotation began again after its status was lost")
	}
	if !finished("nc")(e.cp()) {
		t.Errorf("status.rotations %+v, want nc restored from the record", e.cp().Status.Rotations)
	}
}

// With proceed accept the rotation pauses once every node accepts the new CAs, looks again every
// GuardRequeue, writing nothing while it waits, and goes on once proceed is raised.
func TestRotationPausesAtProceed(t *testing.T) {
	e := newEnv(t, 1, true)
	f, _ := e.rotating(1)
	f.worker("w1", e.secrets())
	paused := caRotation
	paused.Proceed = controlplanev1.ProceedAccept
	e.setRotations(paused)
	cp := e.rotateUntil("pause", rotatingReason(controlplanev1.RotationWaitingForProceedReason))
	wantConditionReason(t, cp, controlplanev1.RotatingCondition, metav1.ConditionTrue, controlplanev1.RotationWaitingForProceedReason, "set its proceed to switch")
	if r := cp.Status.Rotation; r == nil || r.Phase != controlplanev1.RotationPhaseAccept || r.Applied == nil || !*r.Applied || !strings.Contains(r.WaitingFor, "switch") {
		t.Fatalf("status.rotation at the pause %+v", r)
	}
	// The whole reconcile requeues sooner, for its other steps, so the step is called alone to see
	// its own requeue.
	s := &scope{cp: e.cp(), cluster: e.cluster(), client: testClient}
	if res, _, err := e.r.reconcileRotation(t.Context(), s, e.secrets()); err != nil || res.RequeueAfter != rotation.GuardRequeue {
		t.Errorf("the step at the pause requeues after %s (%v), want %s", res.RequeueAfter, err, rotation.GuardRequeue)
	}
	e.wantNoRotationWrite()
	e.setRotations(caRotation)
	e.rotateUntil("end of the rotation", finished("ca"))
}

// No rotation begins before the control plane is initialized, while a control-plane Machine is
// being deleted, while a Machine's install runs, or in a pass that created a Machine; it begins
// once nothing holds it.
func TestRotationGates(t *testing.T) {
	t.Run("the control plane is not initialized", func(t *testing.T) {
		e := newEnv(t, 1, true)
		e.mustReconcile()
		e.wantMachines(1)
		e.setRotations(ncRotation)
		e.mustReconcile()
		if conditions.IsTrue(e.cp(), controlplanev1.InitializedCondition) {
			t.Fatal("the control plane is initialized")
		}
		if e.secrets().Rotation != nil {
			t.Fatal("the rotation began before the control plane was initialized")
		}
		if _, ok := e.secretsSecret().Annotations[secrets.RecordAnnotation]; ok {
			t.Error("the secrets Secret records a rotation before the control plane was initialized")
		}
		if cp := e.cp(); cp.Status.Rotation != nil {
			t.Errorf("status.rotation %+v before the control plane was initialized", cp.Status.Rotation)
		}
		wantConditionReason(t, e.cp(), controlplanev1.RotatingCondition, metav1.ConditionFalse, controlplanev1.NotRotatingReason, "")
		e.wantNoRotationWrite()
	})
	t.Run("an install runs", func(t *testing.T) {
		e := newEnv(t, 1, true)
		f, _ := e.rotating(1)
		w := f.worker("w1", e.secrets())
		e.installing(w.Name)
		e.setRotations(ncRotation)
		e.mustReconcile()
		if e.secrets().Rotation != nil {
			t.Fatal("the rotation began while an install ran")
		}
		wantConditionReason(t, e.cp(), controlplanev1.RotatingCondition, metav1.ConditionFalse, controlplanev1.NotRotatingReason, "the install of the ChalkosConfig w1")
		e.wantNoRotationWrite()
		e.provision(w, f.addrs[w.Name], kubernetesv1.Phase_PHASE_JOINED)
		e.mustReconcile()
		if e.secrets().Rotation == nil {
			t.Fatal("the rotation did not begin once the install was done")
		}
	})
	t.Run("an install runs while a rotation runs", func(t *testing.T) {
		e := newEnv(t, 1, true)
		f, _ := e.rotating(1)
		w := f.worker("w1", e.secrets())
		e.setRotations(caRotation)
		e.mustReconcile()
		if e.secrets().Rotation == nil {
			t.Fatal("the rotation did not begin")
		}
		e.installing(w.Name)
		phase := e.secrets().Rotation.Phase
		e.mustReconcile()
		cp := e.cp()
		wantConditionReason(t, cp, controlplanev1.RotatingCondition, metav1.ConditionTrue, controlplanev1.RotationWaitingForNodesReason, "the install of the ChalkosConfig w1")
		if r := cp.Status.Rotation; r == nil || !strings.Contains(r.WaitingFor, "ChalkosConfig w1") {
			t.Errorf("status.rotation while w1 installs %+v", r)
		}
		if rot := e.secrets().Rotation; rot == nil || rot.Phase != phase || rot.Applied {
			t.Errorf("the rotation %v moved on while an install ran", rot)
		}
	})
	t.Run("an install is only being prepared", func(t *testing.T) {
		for _, msg := range []string{"Reading the image: unauthorized", "Waiting for one of the 4 install slots"} {
			e := newEnv(t, 1, true)
			f, _ := e.rotating(1)
			w := f.worker("w1", e.secrets())
			e.notInstalled(w.Name, bootstrapv1.InstallingReason, msg)
			e.setRotations(ncRotation)
			e.mustReconcile()
			if e.secrets().Rotation == nil {
				t.Errorf("a ChalkosConfig at %q held the rotation", msg)
			}
		}
	})
	t.Run("an installed Machine has no InternalIP", func(t *testing.T) {
		e := newEnv(t, 1, true)
		f, _ := e.rotating(1)
		w := f.worker("w1", e.secrets())
		m := e.machine(w.Name)
		m.Status.Addresses = nil
		if err := testClient.Status().Update(t.Context(), m); err != nil {
			t.Fatal(err)
		}
		e.setRotations(ncRotation)
		e.mustReconcile()
		if e.secrets().Rotation != nil {
			t.Fatal("the rotation began without the installed w1")
		}
		wantConditionReason(t, e.cp(), controlplanev1.RotatingCondition, metav1.ConditionFalse, controlplanev1.NotRotatingReason, "the installed Machine w1 to report an InternalIP")
	})
	t.Run("a Machine's ChalkosConfig is gone", func(t *testing.T) {
		e := newEnv(t, 1, true)
		f, _ := e.rotating(1)
		w := f.worker("w1", e.secrets())
		if err := testClient.Delete(t.Context(), e.config(w.Name)); err != nil {
			t.Fatal(err)
		}
		e.setRotations(ncRotation)
		e.mustReconcile()
		if e.secrets().Rotation != nil {
			t.Fatal("the rotation began without w1, whose ChalkosConfig is gone")
		}
		wantConditionReason(t, e.cp(), controlplanev1.RotatingCondition, metav1.ConditionFalse, controlplanev1.NotRotatingReason, "the ChalkosConfig of the Machine w1, which is not found")
	})
	t.Run("a control-plane Machine is being deleted", func(t *testing.T) {
		e := newEnv(t, 3, true)
		_, ms := e.rotating(3)
		e.deleteHeld(ms[2].Name)
		e.setRotations(ncRotation)
		// The first passes may create the deleted Machine's replacement, which is a step of its own.
		for range 3 {
			e.mustReconcile()
		}
		if e.secrets().Rotation != nil {
			t.Fatal("the rotation began while a control-plane Machine was being deleted")
		}
		wantConditionReason(t, e.cp(), controlplanev1.RotatingCondition, metav1.ConditionFalse, controlplanev1.NotRotatingReason, "to be deleted")
	})
	t.Run("another step ran", func(t *testing.T) {
		e := newEnv(t, 3, true)
		f, ms := e.rotating(1)
		e.setRotations(ncRotation)
		// The second Machine, created by the last pass of rotating, joins; the next pass creates
		// the third, and the rotation waits for the pass after it.
		var second clusterv1.Machine
		for _, m := range e.machines() {
			if m.Name != ms[0].Name {
				second = m
			}
		}
		e.provision(second, f.serve(second.Name, k8s.KindControlPlane, e.secrets()), kubernetesv1.Phase_PHASE_BOOTSTRAPPED)
		e.setMembers(sorted([]clusterv1.Machine{ms[0], second}), f.addrs)
		e.mustReconcile()
		e.wantMachines(3)
		if e.secrets().Rotation != nil {
			t.Fatal("the rotation began in the pass that created a Machine")
		}
		e.mustReconcile()
		if e.secrets().Rotation == nil {
			t.Fatal("the rotation did not begin in the next pass")
		}
	})
}

// A node that does not answer is named in the Rotating condition and status.rotation, and keeps
// the phase from being applied until it answers.
func TestRotationNamesTheNodeItWaitsFor(t *testing.T) {
	e := newEnv(t, 1, true)
	f, _ := e.rotating(1)
	f.worker("w1", e.secrets())
	f.down("w1", true)
	e.setRotations(caRotation)
	cp := e.rotateUntil("wait for w1", func(cp *controlplanev1.ChalkosControlPlane) bool {
		c := conditions.Get(cp, controlplanev1.RotatingCondition)
		return c != nil && c.Reason == controlplanev1.RotationWaitingForNodesReason && strings.Contains(c.Message, "w1")
	})
	if r := cp.Status.Rotation; r == nil || r.Phase != controlplanev1.RotationPhaseAccept || r.Applied != nil && *r.Applied || !strings.Contains(r.WaitingFor, "w1") {
		t.Fatalf("status.rotation while w1 is down %+v", r)
	}
	f.down("w1", false)
	e.rotateUntil("end of the rotation", finished("ca"))
}

// A worker installed from the secrets of before the rotation, as one whose install raced its begin,
// is converged before the accept phase is recorded applied.
func TestRotationConvergesAMachineAddedMidPhase(t *testing.T) {
	e := newEnv(t, 1, true)
	f, _ := e.rotating(1)
	stale := e.secrets()
	paused := caRotation
	paused.Proceed = controlplanev1.ProceedAccept
	e.setRotations(paused)
	e.mustReconcile()
	if e.secrets().Rotation == nil {
		t.Fatal("the rotation did not begin")
	}
	w := f.worker("w1", stale)
	e.rotateUntil("pause", rotatingReason(controlplanev1.RotationWaitingForProceedReason))
	sec := e.secrets()
	if sec.Rotation == nil || sec.Rotation.New == nil || !strings.Contains(f.share(w.Name).CABundle(), sec.Rotation.New.CA.Certificate) {
		t.Fatal("the accept phase was applied without the worker added after its begin")
	}
}

// A save that conflicts with another write of the secrets Secret saves nothing and steps again at
// once.
func TestRotationRetriesAfterAConflict(t *testing.T) {
	e := newEnv(t, 1, true)
	e.rotating(1)
	e.setRotations(ncRotation)
	base, err := client.NewWithWatch(testConfig, client.Options{Scheme: testScheme})
	if err != nil {
		t.Fatal(err)
	}
	armed := true
	e.r.Client = interceptor.NewClient(base, interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if s, ok := obj.(*corev1.Secret); ok && s.Name == secrets.Name(clusterName) && armed {
				armed = false
				other := &corev1.Secret{}
				if err := c.Get(ctx, client.ObjectKeyFromObject(s), other); err != nil {
					return err
				}
				other.Labels["touched"] = "yes"
				if err := c.Update(ctx, other); err != nil {
					return err
				}
			}
			return c.Update(ctx, obj, opts...)
		},
	})
	res := e.mustReconcile()
	if armed || e.secrets().Rotation != nil {
		t.Fatalf("conflicted %v, rotation saved %v", !armed, e.secrets().Rotation != nil)
	}
	if res.RequeueAfter != requeueNow {
		t.Errorf("requeue after %s, want at once", res.RequeueAfter)
	}
	e.mustReconcile()
	if e.secrets().Rotation == nil {
		t.Fatal("the next pass did not begin the rotation")
	}
}

// Removing a running rotation's entry does not stop it: it goes on to its next pause, and the
// entry added again finishes it.
func TestRotationEntryRemoved(t *testing.T) {
	e := newEnv(t, 1, true)
	e.rotating(1)
	e.setRotations(caRotation)
	e.mustReconcile()
	e.setRotations()
	cp := e.rotateUntil("pause", rotatingReason(controlplanev1.RotationWaitingForProceedReason))
	wantConditionReason(t, cp, controlplanev1.RotatingCondition, metav1.ConditionTrue, controlplanev1.RotationWaitingForProceedReason, "gone from spec.rotations")
	e.setRotations(caRotation)
	e.rotateUntil("end of the rotation", finished("ca"))
}

// A rotation the provider did not begin, as one chalkctl began, is not stepped and has no
// status.rotation; the condition says how to finish it. So is one of the kind of the provider's
// that chalkctl began again after the provider's ended outside it.
func TestRotationOfAnotherClient(t *testing.T) {
	t.Run("begun outside", func(t *testing.T) {
		e := newEnv(t, 1, true)
		e.rotating(1)
		s := e.secrets()
		if err := s.BeginRotation(clustersecrets.RotateNodeCA, time.Now()); err != nil {
			t.Fatal(err)
		}
		e.writeSecrets(s)
		e.setRotations(ncRotation)
		before := e.secretsSecret().ResourceVersion
		e.mustReconcile()
		cp := e.cp()
		wantConditionReason(t, cp, controlplanev1.RotatingCondition, metav1.ConditionTrue, controlplanev1.RotatingReason, "chalkctl rotate")
		if cp.Status.Rotation != nil || e.secretsSecret().ResourceVersion != before {
			t.Errorf("status.rotation %+v; Secret written %v", cp.Status.Rotation, e.secretsSecret().ResourceVersion != before)
		}
	})
	t.Run("begun again outside", func(t *testing.T) {
		e := newEnv(t, 1, true)
		e.rotating(1)
		paused := caRotation
		paused.Proceed = controlplanev1.ProceedAccept
		s := e.secrets()
		e.setRotations(paused)
		e.mustReconcile()
		if e.secrets().Rotation == nil {
			t.Fatal("the rotation did not begin")
		}
		// Another client ends the provider's rotation and begins one of the same kind.
		if err := s.BeginRotation(clustersecrets.RotateKubernetesCA, time.Now().Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
		e.writeSecrets(s)
		e.mustReconcile()
		cp := e.cp()
		wantConditionReason(t, cp, controlplanev1.RotatingCondition, metav1.ConditionTrue, controlplanev1.RotatingReason, "did not begin")
		if cp.Status.Rotation != nil || !finished("ca")(cp) {
			t.Errorf("status.rotation %+v, rotations %+v; want none running and ca finished", cp.Status.Rotation, cp.Status.Rotations)
		}
		before := e.secretsSecret().ResourceVersion
		e.mustReconcile()
		if e.secretsSecret().ResourceVersion != before {
			t.Error("the provider wrote the secrets of a rotation it did not begin")
		}
	})
}

// A Machine whose documents cannot be built stops the step with an internal error, which the
// Rotating condition reports.
func TestRotationDocumentsError(t *testing.T) {
	e := newEnv(t, 1, true)
	f, _ := e.rotating(1)
	// A pool's files may not hold a Cluster document.
	f.worker("w1", e.secrets(), clusterFile("other.local"))
	e.setRotations(ncRotation)
	e.mustReconcile()
	wantConditionReason(t, e.cp(), controlplanev1.RotatingCondition, metav1.ConditionUnknown, controlplanev1.RotatingInternalErrorReason, "the Machine w1")
	if e.secrets().Rotation != nil {
		t.Error("the rotation began without the documents of w1")
	}
}

// The reconciler keeps one rotation Driver per Cluster across reconciles and drops it once the
// control plane is being deleted.
func TestRotationDriverPerCluster(t *testing.T) {
	e := newEnv(t, 1, true)
	e.rotating(1)
	paused := caRotation
	paused.Proceed = controlplanev1.ProceedAccept
	e.setRotations(paused)
	e.mustReconcile()
	uid := e.cluster().UID
	d := e.r.drivers[uid]
	if d == nil || d.Timeout != rotationTimeout {
		t.Fatalf("the Cluster's driver %+v", d)
	}
	e.mustReconcile()
	if e.r.drivers[uid] != d {
		t.Error("a second pass made another driver")
	}
	if err := testClient.Delete(t.Context(), e.cp()); err != nil {
		t.Fatal(err)
	}
	e.mustReconcile()
	if _, ok := e.r.drivers[uid]; ok {
		t.Error("the driver of a control plane being deleted is kept")
	}
}

// A failed step's message names the node it failed on, also when the error reads only as what it
// means.
func TestStepError(t *testing.T) {
	err := &rotation.PhaseError{Err: sdk.Named("w1", connect.NewError(connect.CodeUnavailable, "dial tcp 10.0.0.9:50000: connection refused"))}
	if got := stepError(err); got != "w1: unreachable" {
		t.Errorf("stepError = %q, want %q", got, "w1: unreachable")
	}
	if got := stepError(sdk.Named("w1", errors.New("the share is refused"))); got != "w1: the share is refused" {
		t.Errorf("stepError = %q, want the error naming w1 once", got)
	}
}

// kubeconfigOf is the CA bundle the cluster's kubeconfig Secret trusts and its client certificate.
func (e *env) kubeconfigOf() (string, *x509.Certificate) {
	e.t.Helper()
	var s corev1.Secret
	if err := testClient.Get(e.t.Context(), client.ObjectKey{Namespace: e.ns, Name: clusterName + "-kubeconfig"}, &s); err != nil {
		e.t.Fatal(err)
	}
	cfg, err := clientcmd.Load(s.Data["value"])
	if err != nil {
		e.t.Fatal(err)
	}
	c := cfg.Clusters[clusterName]
	if c == nil {
		e.t.Fatalf("the kubeconfig has no cluster %s", clusterName)
	}
	return string(c.CertificateAuthorityData), clientCert(e.t, &s)
}

// wantKubeconfigOf fails the test unless the kubeconfig trusts the Kubernetes CAs of s, in their
// order, and its client certificate is of the CA s issues kubeconfigs from.
func (e *env) wantKubeconfigOf(s clustersecrets.Secrets, when string) {
	e.t.Helper()
	bundle, cert := e.kubeconfigOf()
	if bundle != s.Kubernetes.CABundle() {
		e.t.Errorf("%s: the kubeconfig trusts %d CAs, not the Kubernetes CAs of the secrets in their order", when, strings.Count(bundle, "BEGIN CERTIFICATE"))
	}
	ca, err := pki.ParseCertificate([]byte(s.KubeconfigCA().Certificate))
	if err != nil {
		e.t.Fatal(err)
	}
	if err := cert.CheckSignatureFrom(ca); err != nil {
		e.t.Errorf("%s: the kubeconfig's certificate is not of the CA the secrets issue kubeconfigs from: %v", when, err)
	}
}

// Each phase change of a rotation of the Kubernetes CAs re-issues the kubeconfig Secret in the
// pass that saved it: it trusts the CAs the API server trusts and presents, and its certificate is
// of the CA the secrets issue kubeconfigs from.
func TestKubeconfigFollowsTheKubernetesCAs(t *testing.T) {
	e := newEnv(t, 1, true)
	e.rotating(1)
	old := e.secrets()
	e.wantKubeconfigOf(old, "before the rotation")
	_, oldCert := e.kubeconfigOf()
	paused := caRotation
	paused.Proceed = controlplanev1.ProceedAccept
	e.setRotations(paused)
	e.mustReconcile()
	begun := e.secrets()
	if begun.Rotation == nil {
		t.Fatal("the rotation did not begin")
	}
	e.wantKubeconfigOf(begun, "after the begin")
	if bundle, _ := e.kubeconfigOf(); strings.Count(bundle, "BEGIN CERTIFICATE") != 2 {
		t.Errorf("after the begin the kubeconfig trusts %d CAs, want the old and the new", strings.Count(bundle, "BEGIN CERTIFICATE"))
	}

	e.rotateUntil("pause", rotatingReason(controlplanev1.RotationWaitingForProceedReason))
	applied := e.secrets()
	e.wantKubeconfigOf(applied, "at the pause")
	if _, cert := e.kubeconfigOf(); cert.Equal(oldCert) {
		t.Error("at the pause the kubeconfig's certificate is still the one of before the rotation")
	}

	// Every pass from here on checks the kubeconfig against the secrets it ends with.
	e.setRotations(caRotation)
	for range 200 {
		e.mustReconcile()
		e.wantKubeconfigOf(e.secrets(), "during the rotation")
		if finished("ca")(e.cp()) {
			break
		}
	}
	if !finished("ca")(e.cp()) {
		t.Fatal("the rotation did not finish")
	}
	if bundle, _ := e.kubeconfigOf(); strings.Count(bundle, "BEGIN CERTIFICATE") != 1 {
		t.Errorf("after the finish the kubeconfig trusts %d CAs, want the new alone", strings.Count(bundle, "BEGIN CERTIFICATE"))
	}
}

// A rotation that ends outside the provider while the record holds 16 outcomes drops the oldest outcome
// that names no entry of spec.rotations, a policy's, and keeps those of the entries, so none of
// them begins again.
func TestSettleKeepsTheSpecOutcomes(t *testing.T) {
	e := newEnv(t, 1, true)
	e.rotating(1)
	paused := caRotation
	paused.Proceed = controlplanev1.ProceedAccept
	rs := []controlplanev1.ChalkosControlPlaneRotation{paused}
	var outcomes []secrets.Outcome
	for i := range 15 {
		id := fmt.Sprintf("s%d", i)
		rs = append(rs, controlplanev1.ChalkosControlPlaneRotation{ID: id, Kind: controlplanev1.RotateNodeCA, Proceed: controlplanev1.ProceedFinish})
		outcomes = append(outcomes, secrets.Outcome{ID: id, Kind: clustersecrets.RotateNodeCA, Source: string(controlplanev1.RotationSourceSpec), FinishedAt: time.Now().UTC().Truncate(time.Second)})
		if i == 0 {
			outcomes = append(outcomes, secrets.Outcome{ID: "auto-node-ca-20260101", Kind: clustersecrets.RotateNodeCA, Source: string(controlplanev1.RotationSourcePolicy), FinishedAt: time.Now().UTC().Truncate(time.Second)})
		}
	}
	s := e.secrets()
	e.setRotations(paused)
	e.mustReconcile()
	if e.secrets().Rotation == nil {
		t.Fatal("the rotation did not begin")
	}
	// The record holds 15 outcomes besides the running rotation, which another client then ends,
	// beginning one of the same kind.
	rec := e.record()
	rec.Outcomes = outcomes
	data, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	sec := e.secretsSecret()
	sec.Annotations[secrets.RecordAnnotation] = string(data)
	if err := testClient.Update(t.Context(), sec); err != nil {
		t.Fatal(err)
	}
	e.setRotations(rs...)
	if err := s.BeginRotation(clustersecrets.RotateKubernetesCA, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	e.writeSecrets(s)

	e.mustReconcile()
	got := e.record()
	var ids []string
	for _, o := range got.Outcomes {
		ids = append(ids, o.ID)
	}
	if len(ids) != secrets.MaxOutcomes || slices.Contains(ids, "auto-node-ca-20260101") || !slices.Contains(ids, "s0") || !slices.Contains(ids, "ca") {
		t.Fatalf("outcomes %v, want s0 to s14 and ca without the policy's", ids)
	}
	if got.Running != nil {
		t.Errorf("the record names %+v running after the settle, want none", got.Running)
	}
}

// listHook runs after once, right after the first list of ChalkosConfigs it reads.
type listHook struct {
	client.Reader
	after func()
}

func (h *listHook) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	err := h.Reader.List(ctx, list, opts...)
	if _, ok := list.(*bootstrapv1.ChalkosConfigList); ok && err == nil && h.after != nil {
		after := h.after
		h.after = nil
		after()
	}
	return err
}

// An install that begins after the rotation listed the Machines fences the secrets Secret, as the
// bootstrap provider does: the Step fails with a conflict and saves nothing, and the next pass
// waits for the install.
func TestRotationFencedByAnInstall(t *testing.T) {
	e := newEnv(t, 1, true)
	f, _ := e.rotating(1)
	w := f.worker("w1", e.secrets())
	e.notInstalled(w.Name, bootstrapv1.InstallingReason, "Reading the image")
	e.setRotations(ncRotation)
	// The bootstrap provider read the secrets at this version.
	read := e.secretsSecret().ResourceVersion
	e.r.APIReader = &listHook{Reader: testClient, after: func() {
		e.installing(w.Name)
		ok, err := secrets.FenceInstall(t.Context(), testClient, client.ObjectKeyFromObject(e.cluster()), read, w.Name+"@2026-11-29T20:00:00Z")
		if err != nil || !ok {
			t.Fatalf("FenceInstall = %v, %v", ok, err)
		}
	}}
	res := e.mustReconcile()
	if e.secrets().Rotation != nil {
		t.Fatal("the rotation began although an install began after the Machines were listed")
	}
	if res.RequeueAfter != requeueNow {
		t.Errorf("requeue after %s, want at once", res.RequeueAfter)
	}
	e.mustReconcile()
	if e.secrets().Rotation != nil {
		t.Fatal("the rotation began while the install ran")
	}
	wantConditionReason(t, e.cp(), controlplanev1.RotatingCondition, metav1.ConditionFalse, controlplanev1.NotRotatingReason, "the install of the ChalkosConfig w1")
}
