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
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/conditions"

	kubernetesv1 "github.com/trevex/chalkos/pkg/api/kubernetes/v1"

	controlplanev1 "github.com/trevex/cluster-api-provider-chalkos/controlplane/api/v1alpha1"
	"github.com/trevex/cluster-api-provider-chalkos/pkg/node/nodetest"
)

// markUnhealthy marks the Machine name, as of the test clock's now, as a MachineHealthCheck marks
// one that fails its checks: HealthCheckSucceeded False, and, when toOwner, OwnerRemediated False,
// leaving it to the control plane.
func (e *env) markUnhealthy(name string, toOwner bool) {
	e.t.Helper()
	m := e.machine(name)
	now := metav1.NewTime(e.clock.Now())
	conditions.Set(m, metav1.Condition{Type: clusterv1.MachineHealthCheckSucceededCondition, Status: metav1.ConditionFalse,
		Reason: clusterv1.MachineHealthCheckUnhealthyNodeReason, Message: "Health check failed", LastTransitionTime: now})
	if toOwner {
		conditions.Set(m, metav1.Condition{Type: clusterv1.MachineOwnerRemediatedCondition, Status: metav1.ConditionFalse,
			Reason: clusterv1.MachineOwnerRemediatedWaitingForRemediationReason, Message: "Waiting for remediation", LastTransitionTime: now})
	}
	if err := testClient.Status().Update(e.t.Context(), m); err != nil {
		e.t.Fatal(err)
	}
}

// markHealthy marks the Machine name as a MachineHealthCheck marks one that passes its checks.
func (e *env) markHealthy(name string) {
	e.t.Helper()
	m := e.machine(name)
	conditions.Set(m, metav1.Condition{Type: clusterv1.MachineHealthCheckSucceededCondition, Status: metav1.ConditionTrue, Reason: clusterv1.MachineHealthCheckSucceededReason})
	if err := testClient.Status().Update(e.t.Context(), m); err != nil {
		e.t.Fatal(err)
	}
}

// wantOwnerRemediated fails the test unless the Machine name's OwnerRemediated is False with the
// reason and a message that holds the text.
func (e *env) wantOwnerRemediated(name, reason, text string) {
	e.t.Helper()
	e.wantMachineCondition(name, clusterv1.MachineOwnerRemediatedCondition, metav1.ConditionFalse, reason, text)
}

// annotate sets the ChalkosControlPlane's annotation key to value.
func (e *env) annotate(key, value string) {
	e.t.Helper()
	cp := e.cp()
	original := cp.DeepCopy()
	metav1.SetMetaDataAnnotation(&cp.ObjectMeta, key, value)
	if err := testClient.Patch(e.t.Context(), cp, client.MergeFrom(original)); err != nil {
		e.t.Fatal(err)
	}
}

// inProgress is the remediation the ChalkosControlPlane records as in progress; ok is false when
// it records none.
func (e *env) inProgress() (d remediationData, ok bool) {
	e.t.Helper()
	v, ok := e.cp().Annotations[controlplanev1.RemediationInProgressAnnotation]
	if !ok {
		return remediationData{}, false
	}
	d, err := remediationDataOf(v)
	if err != nil {
		e.t.Fatal(err)
	}
	return d, true
}

// The unhealthy Machine is deleted, recorded as in progress, and replaced once its hook took it
// out of etcd; no second step follows in the same pass.
func TestRemediationReplacesTheUnhealthyMachine(t *testing.T) {
	e := newEnv(t, 3, true)
	rec := events.NewFakeRecorder(50)
	e.r.Recorder = rec
	ms, addrs := e.rollingControlPlane(3)
	e.markUnhealthy(ms[1].Name, true)
	e.mustReconcile()
	if got := e.deleted(); !slices.Equal(got, []string{ms[1].Name}) {
		t.Fatalf("deleted %v, want the unhealthy %s", got, ms[1].Name)
	}
	e.wantMachines(3)
	e.wantOwnerRemediated(ms[1].Name, controlplanev1.MachineRemediationMachineDeletingReason, "Machine is deleting")
	if d, ok := e.inProgress(); !ok || d.Machine != ms[1].Name || d.RetryCount != 0 {
		t.Errorf("in progress %+v, %v; want %s with no retry", d, ok, ms[1].Name)
	}
	wantConditionReason(t, e.cp(), controlplanev1.RemediatingCondition, metav1.ConditionTrue, controlplanev1.RemediatingReason, "Machine is deleting")
	if !slices.ContainsFunc(drain(rec), func(ev string) bool { return strings.Contains(ev, "Remediating") && strings.Contains(ev, ms[1].Name) }) {
		t.Error("no event names the remediated Machine")
	}
	e.mustReconcile()
	e.wantOwnerRemediated(ms[1].Name, controlplanev1.MachineRemediationMachineDeletingReason, "Machine is deleting")

	e.finishRemoval(ms[1].Name, []clusterv1.Machine{ms[0], ms[2]}, addrs)
	e.mustReconcile()
	e.mustReconcile()
	e.wantMachines(3)
	if _, ok := e.inProgress(); ok {
		t.Error("the remediation stays in progress once the replacement exists")
	}
}

// A control plane whose Machine's node does not answer and whose member is unhealthy remediates
// it: its hook has a peer remove the member.
func TestRemediationOfAMachineThatDoesNotAnswer(t *testing.T) {
	e := newEnv(t, 3, true)
	ms, addrs := e.rollingControlPlane(3)
	gone := ms[0]
	e.setUnhealthy(ms, addrs, gone.Name)
	e.fake.Update(addrs[gone.Name], func(n *nodetest.Node) { n.Err = nodetest.Unreachable(addrs[gone.Name]) })
	e.markUnhealthy(gone.Name, true)
	e.mustReconcile()
	if got := e.deleted(); !slices.Equal(got, []string{gone.Name}) {
		t.Fatalf("deleted %v, want %s", got, gone.Name)
	}
	e.markWaiting(gone.Name)
	e.mustReconcile()
	if e.hooked(gone.Name) {
		t.Fatal("the hook stays")
	}
	if got := e.removed(ms[1:], addrs); !slices.Contains(got, gone.Name) {
		t.Errorf("the peers removed %v, want %s", got, gone.Name)
	}
	e.release(gone.Name)
	e.mustReconcile()
	e.wantMachines(3)
}

// Before the control plane is initialized, a stuck first Machine is replaced without the etcd
// gates.
func TestRemediationBeforeInitialization(t *testing.T) {
	e := newEnv(t, 3, true)
	e.serveImage()
	e.setFiles(clusterFile("lab.local"), systemDiskFile)
	e.mustReconcile()
	first := e.wantMachines(1)[0]
	e.hold(first.Name)
	e.markUnhealthy(first.Name, true)
	e.mustReconcile()
	if got := e.deleted(); !slices.Equal(got, []string{first.Name}) {
		t.Fatalf("deleted %v, want the first Machine", got)
	}
	e.mustReconcile()
	if e.hooked(first.Name) {
		t.Fatal("a Machine never reached keeps its hook")
	}
	e.release(first.Name)
	e.mustReconcile()
	if ms := e.wantMachines(1); ms[0].Name == first.Name {
		t.Fatal("no new first Machine")
	}
}

// A pass that remediates the only Machine of a control plane that is not initialized neither
// bootstraps it nor marks the control plane initialized, though its node could be bootstrapped:
// the Machine is going.
func TestRemediationBeforeInitializationDoesNotBootstrap(t *testing.T) {
	const addr = "10.0.0.1"
	e := newEnv(t, 1, true)
	e.serveImage()
	e.setFiles(clusterFile("lab.local"), systemDiskFile)
	e.mustReconcile()
	first := e.wantMachines(1)[0]
	e.hold(first.Name)
	e.provision(first, addr, kubernetesv1.Phase_PHASE_WAITING)
	e.bootstrapsTo(addr)
	e.markUnhealthy(first.Name, true)
	e.mustReconcile()
	if got := e.deleted(); !slices.Equal(got, []string{first.Name}) {
		t.Fatalf("deleted %v, want the first Machine", got)
	}
	if n := e.bootstraps(addr); n != 0 {
		t.Errorf("%d bootstraps of the remediated Machine", n)
	}
	cp := e.cp()
	if ptr.Deref(cp.Status.Initialization.ControlPlaneInitialized, false) {
		t.Fatal("the control plane is initialized on the remediated Machine")
	}
	if cp.Status.BootstrappedMachine != "" {
		t.Errorf("bootstrapped Machine %q, want none", cp.Status.BootstrappedMachine)
	}
}

// Each gate keeps the unhealthy Machine, with its reason, and the MachineHealthCheck's verdict; a
// waiting pass writes nothing. A pass that removed an etcd member leaves the Machine as it is.
func TestRemediationGates(t *testing.T) {
	for name, tc := range map[string]struct {
		replicas int32
		setup    func(e *env, ms []clusterv1.Machine, addrs map[string]string)
		reason   string
		text     string
		quiet    bool
	}{
		"a Machine being deleted": {3, func(e *env, ms []clusterv1.Machine, _ map[string]string) { e.deleteHeld(ms[2].Name) },
			controlplanev1.MachineRemediationDeferredReason, "being deleted", false},
		"a remediation in progress": {3, func(e *env, _ []clusterv1.Machine, _ map[string]string) {
			e.setReplicas(5)
			e.annotate(controlplanev1.RemediationInProgressAnnotation, remediationData{Machine: "c1-cp-gone", Timestamp: metav1.NewTime(e.clock.Now().Add(time.Hour))}.String())
		}, controlplanev1.MachineRemediationDeferredReason, "c1-cp-gone", false},
		"version skew": {3, func(e *env, _ []clusterv1.Machine, _ map[string]string) { e.setVersion("v1.39.1") },
			controlplanev1.MachineRemediationDeferredReason, "more than one minor", true},
		"a replacement the image refuses": {3, func(e *env, _ []clusterv1.Machine, _ map[string]string) {
			e.setFiles(clusterFile("lab.local"), systemDiskFile, unknownFile)
		}, controlplanev1.MachineRemediationDeferredReason, "refuses", true},
		"one Machine": {1, nil, controlplanev1.MachineCannotBeRemediatedReason, "three replicas", true},
		"etcd's quorum": {3, func(e *env, ms []clusterv1.Machine, addrs map[string]string) { e.setUnhealthy(ms, addrs, ms[0].Name, ms[1].Name) },
			controlplanev1.MachineCannotBeRemediatedReason, "quorum", true},
		"a Machine that joins": {3, func(e *env, ms []clusterv1.Machine, addrs map[string]string) {
			e.setStatus(addrs[ms[2].Name], kubernetesv1.Phase_PHASE_JOINING, false)
		}, controlplanev1.MachineRemediationDeferredReason, "to join", true},
		"a learner": {3, func(e *env, ms []clusterv1.Machine, addrs map[string]string) {
			for _, m := range ms {
				e.fake.Update(addrs[m.Name], func(n *nodetest.Node) { n.Members[2].Learner = true })
			}
		}, controlplanev1.MachineRemediationDeferredReason, "learner", true},
		"no other healthy components": {3, func(e *env, ms []clusterv1.Machine, addrs map[string]string) {
			for _, m := range ms[1:] {
				pods := currentPods()
				pods[1].Ready, pods[1].Message = false, "kube-controller-manager is not Ready"
				e.setPods(addrs[m.Name], pods)
			}
		}, controlplanev1.MachineCannotBeRemediatedReason, "control plane whose", true},
		"an etcd member removed in the same pass": {3, func(e *env, ms []clusterv1.Machine, addrs map[string]string) { e.addMember(ms, addrs, orphanMember) },
			clusterv1.MachineOwnerRemediatedWaitingForRemediationReason, "Waiting for remediation", false},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, tc.replicas, true)
			ms, addrs := e.rollingControlPlane(int(tc.replicas))
			if tc.setup != nil {
				tc.setup(e, ms, addrs)
			}
			e.markUnhealthy(ms[0].Name, true)
			e.mustReconcile()
			if slices.Contains(e.deleted(), ms[0].Name) {
				t.Fatal("the unhealthy Machine is deleted")
			}
			e.wantOwnerRemediated(ms[0].Name, tc.reason, tc.text)
			e.wantMachineCondition(ms[0].Name, clusterv1.MachineHealthCheckSucceededCondition, metav1.ConditionFalse, clusterv1.MachineHealthCheckUnhealthyNodeReason, "")
			if tc.quiet {
				e.wantNoWrite()
			}
		})
	}
}

// A control plane of more than one Machine that is not initialized passes the gates of an
// initialized one, since its Machines may hold etcd's data. Here no other Machine has healthy
// control-plane components: the health conditions wait for the initialization.
func TestRemediationOfManyMachinesBeforeInitialization(t *testing.T) {
	e := newEnv(t, 3, true)
	ms, addrs := e.rollingControlPlane(3)
	// The bootstrapped node has not applied the add-ons, so the control plane stays uninitialized.
	cp := e.cp()
	e.setStatus(addrs[cp.Status.BootstrappedMachine], kubernetesv1.Phase_PHASE_BOOTSTRAPPED, false)
	cp.Status.Initialization.ControlPlaneInitialized = nil
	if err := testClient.Status().Update(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	e.markUnhealthy(ms[0].Name, true)
	e.mustReconcile()
	if ptr.Deref(e.cp().Status.Initialization.ControlPlaneInitialized, false) {
		t.Fatal("the control plane is initialized")
	}
	if got := e.deleted(); len(got) != 0 {
		t.Fatalf("deleted %v", got)
	}
	e.wantOwnerRemediated(ms[0].Name, controlplanev1.MachineCannotBeRemediatedReason, "control plane whose")
}

// The record of a remediation is on the server before the Machine is deleted, so a crash in between
// keeps it; a Machine whose deletion fails keeps the record and says so in OwnerRemediated.
func TestRemediationDeleteFails(t *testing.T) {
	e := newEnv(t, 3, true)
	ms, _ := e.rollingControlPlane(3)
	e.markUnhealthy(ms[1].Name, true)
	base, err := client.NewWithWatch(testConfig, client.Options{Scheme: testScheme})
	if err != nil {
		t.Fatal(err)
	}
	// recorded tells whether the server held the record when the Machine was deleted.
	recorded := false
	e.r.Client = interceptor.NewClient(base, interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*clusterv1.Machine); ok {
				_, recorded = e.inProgress()
				return errors.New("injected")
			}
			return c.Delete(ctx, obj, opts...)
		},
	})
	if _, err := e.reconcile(); err == nil || !strings.Contains(err.Error(), "injected") {
		t.Fatalf("reconcile: %v, want the injected error", err)
	}
	if !recorded {
		t.Error("the Machine was deleted before the record was written")
	}
	if d, ok := e.inProgress(); !ok || d.Machine != ms[1].Name {
		t.Errorf("in progress %+v, %v; want %s", d, ok, ms[1].Name)
	}
	e.wantOwnerRemediated(ms[1].Name, controlplanev1.MachineRemediationInternalErrorReason, "controller logs")
}

// OwnerRemediated is written as the only condition the control plane owns: a HealthCheckSucceeded
// that a MachineHealthCheck changed after the Machines were listed stays.
func TestOwnerRemediatedKeepsHealthCheckSucceeded(t *testing.T) {
	e := newEnv(t, 1, true)
	ms, _ := e.rollingControlPlane(1)
	e.markUnhealthy(ms[0].Name, true)
	base, err := client.NewWithWatch(testConfig, client.Options{Scheme: testScheme})
	if err != nil {
		t.Fatal(err)
	}
	const changed = "Changed meanwhile"
	done := false
	// Before the OwnerRemediated write, the MachineHealthCheck changes HealthCheckSucceeded on the
	// server, so the reconciler's copy is stale.
	meanwhile := func(obj client.Object) {
		m, ok := obj.(*clusterv1.Machine)
		if done || !ok || !conditions.IsFalse(m, clusterv1.MachineOwnerRemediatedCondition) ||
			conditions.GetReason(m, clusterv1.MachineOwnerRemediatedCondition) != controlplanev1.MachineCannotBeRemediatedReason {
			return
		}
		done = true
		server := e.machine(m.Name)
		c := conditions.Get(server, clusterv1.MachineHealthCheckSucceededCondition)
		c.Message = changed
		conditions.Set(server, *c)
		if err := testClient.Status().Update(t.Context(), server); err != nil {
			t.Fatal(err)
		}
	}
	e.r.Client = interceptor.NewClient(base, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
			meanwhile(obj)
			return c.SubResource(sub).Patch(ctx, obj, p, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			meanwhile(obj)
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	})
	e.mustReconcile()
	if !done {
		t.Fatal("no OwnerRemediated write")
	}
	e.wantOwnerRemediated(ms[0].Name, controlplanev1.MachineCannotBeRemediatedReason, "three replicas")
	e.wantMachineCondition(ms[0].Name, clusterv1.MachineHealthCheckSucceededCondition, metav1.ConditionFalse, clusterv1.MachineHealthCheckUnhealthyNodeReason, changed)
}

// A Machine healthy again loses OwnerRemediated; Remediating names an unhealthy Machine that is
// not left to the control plane.
func TestHealthyAgainLosesOwnerRemediated(t *testing.T) {
	e := newEnv(t, 1, true)
	ms, _ := e.rollingControlPlane(1)
	e.markUnhealthy(ms[0].Name, true)
	e.mustReconcile()
	e.wantOwnerRemediated(ms[0].Name, controlplanev1.MachineCannotBeRemediatedReason, "three replicas")
	wantConditionReason(t, e.cp(), controlplanev1.RemediatingCondition, metav1.ConditionTrue, controlplanev1.RemediatingReason, "three replicas")
	e.markHealthy(ms[0].Name)
	e.mustReconcile()
	if c := conditions.Get(e.machine(ms[0].Name), clusterv1.MachineOwnerRemediatedCondition); c != nil {
		t.Errorf("OwnerRemediated %+v stays", c)
	}
	wantConditionReason(t, e.cp(), controlplanev1.RemediatingCondition, metav1.ConditionFalse, controlplanev1.NotRemediatingReason, "")
	e.markUnhealthy(ms[0].Name, false)
	e.mustReconcile()
	wantConditionReason(t, e.cp(), controlplanev1.RemediatingCondition, metav1.ConditionFalse, controlplanev1.NotRemediatingReason, "not to be remediated")
}

// A stale record of a remediation in progress is cleared: the control plane has its replicas, even
// though no Machine was created after the record; a record that cannot be read goes with a Warning
// event.
func TestStaleRemediationRecordIsCleared(t *testing.T) {
	for name, tc := range map[string]struct {
		value   func(e *env) string
		warning bool
	}{
		"replicas reached": {func(e *env) string {
			return remediationData{Machine: "c1-cp-gone", Timestamp: metav1.NewTime(e.clock.Now().Add(time.Hour))}.String()
		}, false},
		"unreadable": {func(*env) string { return "{" }, true},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, 3, true)
			rec := events.NewFakeRecorder(50)
			e.r.Recorder = rec
			e.rollingControlPlane(3)
			drain(rec)
			e.annotate(controlplanev1.RemediationInProgressAnnotation, tc.value(e))
			e.mustReconcile()
			if _, ok := e.cp().Annotations[controlplanev1.RemediationInProgressAnnotation]; ok {
				t.Error("the stale record stays")
			}
			warned := slices.ContainsFunc(drain(rec), func(ev string) bool {
				return strings.HasPrefix(ev, "Warning RemediationRecordDropped")
			})
			if warned != tc.warning {
				t.Errorf("a Warning event %v, want %v", warned, tc.warning)
			}
		})
	}
}

// The Machine to remediate first is picked as Cluster API's own control plane picks it: one a
// user marked, then one without a nodeRef, then one whose EtcdMemberHealthy, EtcdPodHealthy,
// APIServerPodHealthy, ControllerManagerPodHealthy or SchedulerPodHealthy is not True, in that
// order, then the oldest, then by name.
func TestPickForRemediation(t *testing.T) {
	machine := func(name string, created int64, change func(*clusterv1.Machine)) *clusterv1.Machine {
		m := &clusterv1.Machine{ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.Unix(created, 0)}}
		m.Status.NodeRef = clusterv1.MachineNodeReference{Name: name}
		for _, typ := range healthConditions {
			conditions.Set(m, metav1.Condition{Type: typ, Status: metav1.ConditionTrue, Reason: "Healthy"})
		}
		if change != nil {
			change(m)
		}
		return m
	}
	unhealthy := func(typ string) func(*clusterv1.Machine) {
		return func(m *clusterv1.Machine) {
			conditions.Set(m, metav1.Condition{Type: typ, Status: metav1.ConditionFalse, Reason: "NotHealthy"})
		}
	}
	marked := func(m *clusterv1.Machine) {
		metav1.SetMetaDataAnnotation(&m.ObjectMeta, clusterv1.RemediateMachineAnnotation, "")
	}
	noNode := func(m *clusterv1.Machine) { m.Status.NodeRef = clusterv1.MachineNodeReference{} }
	for name, tc := range map[string]struct {
		candidates []*clusterv1.Machine
		want       string
	}{
		"the oldest":           {[]*clusterv1.Machine{machine("a", 100, nil), machine("b", 50, nil)}, "b"},
		"by name among equals": {[]*clusterv1.Machine{machine("b", 50, nil), machine("a", 50, nil)}, "a"},
		"scheduler":            {[]*clusterv1.Machine{machine("a", 50, nil), machine("b", 100, unhealthy(controlplanev1.MachineSchedulerPodHealthyCondition))}, "b"},
		"API server before scheduler": {[]*clusterv1.Machine{machine("a", 50, unhealthy(controlplanev1.MachineSchedulerPodHealthyCondition)),
			machine("b", 100, unhealthy(controlplanev1.MachineAPIServerPodHealthyCondition))}, "b"},
		"etcd pod before API server": {[]*clusterv1.Machine{machine("a", 50, unhealthy(controlplanev1.MachineAPIServerPodHealthyCondition)),
			machine("b", 100, unhealthy(controlplanev1.MachineEtcdPodHealthyCondition))}, "b"},
		"etcd member before etcd pod": {[]*clusterv1.Machine{machine("a", 50, unhealthy(controlplanev1.MachineEtcdPodHealthyCondition)),
			machine("b", 100, unhealthy(controlplanev1.MachineEtcdMemberHealthyCondition))}, "b"},
		"no nodeRef before etcd": {[]*clusterv1.Machine{machine("a", 50, unhealthy(controlplanev1.MachineEtcdMemberHealthyCondition)), machine("b", 100, noNode)}, "b"},
		"marked before no nodeRef": {[]*clusterv1.Machine{machine("a", 50, noNode), machine("b", 100, marked)}, "b"},
	} {
		if got := pickForRemediation(tc.candidates); got.Name != tc.want {
			t.Errorf("%s: picked %s, want %s", name, got.Name, tc.want)
		}
	}
}

// setRemediation sets the ChalkosControlPlane's spec.remediation.
func (e *env) setRemediation(spec controlplanev1.ChalkosControlPlaneRemediationSpec) {
	e.t.Helper()
	cp := e.cp()
	cp.Spec.Remediation = spec
	if err := testClient.Update(e.t.Context(), cp); err != nil {
		e.t.Fatal(err)
	}
}

// recordRemediation gives the Machine name the record of a replacement: the remediation of the
// Machine of, ago before the test clock's now, with the retries.
func (e *env) recordRemediation(name, of string, ago time.Duration, retries int) {
	e.t.Helper()
	m := e.machine(name)
	original := m.DeepCopy()
	metav1.SetMetaDataAnnotation(&m.ObjectMeta, controlplanev1.RemediationForAnnotation,
		remediationData{Machine: of, Timestamp: metav1.NewTime(e.clock.Now().Add(-ago)), RetryCount: retries}.String())
	if err := testClient.Patch(e.t.Context(), m, client.MergeFrom(original)); err != nil {
		e.t.Fatal(err)
	}
}

// wantLastRemediation fails the test unless status.lastRemediation names the Machine with the
// retries.
func wantLastRemediation(t *testing.T, cp *controlplanev1.ChalkosControlPlane, machine string, retries int32) {
	t.Helper()
	l := cp.Status.LastRemediation
	if l.Machine != machine || l.RetryCount == nil || *l.RetryCount != retries || l.Time.IsZero() {
		t.Fatalf("lastRemediation %+v, want %s with %d retries", l, machine, retries)
	}
}

// A replacement that turns unhealthy within minHealthyPeriodSeconds is a retry: it waits for
// retryPeriodSeconds, stops at maxRetry, and counts up; later, or once out of date, it starts a new
// sequence. So does a Machine whose record cannot be read.
func TestRemediationRetries(t *testing.T) {
	for name, tc := range map[string]struct {
		spec    controlplanev1.ChalkosControlPlaneRemediationSpec
		record  string
		ago     time.Duration
		retries int
		stamp   bool
		reason  string
		text    string
		count   int
	}{
		"no record":                  {count: 0},
		"a retry":                    {record: "c1-cp-first", ago: 10 * time.Minute, retries: 0, count: 1},
		"a later retry":              {spec: controlplanev1.ChalkosControlPlaneRemediationSpec{MaxRetry: ptr.To[int32](3)}, record: "c1-cp-first", ago: 10 * time.Minute, retries: 2, count: 3},
		"after minHealthyPeriod":     {record: "c1-cp-first", ago: 2 * time.Hour, retries: 3, count: 0},
		"a shorter minHealthyPeriod": {spec: controlplanev1.ChalkosControlPlaneRemediationSpec{MinHealthyPeriodSeconds: ptr.To[int32](300)}, record: "c1-cp-first", ago: 10 * time.Minute, retries: 1, count: 0},
		"maxRetry reached": {spec: controlplanev1.ChalkosControlPlaneRemediationSpec{MaxRetry: ptr.To[int32](2)}, record: "c1-cp-first", ago: 10 * time.Minute, retries: 2,
			reason: controlplanev1.MachineCannotBeRemediatedReason, text: "maxRetry"},
		"out of date": {spec: controlplanev1.ChalkosControlPlaneRemediationSpec{MaxRetry: ptr.To[int32](1)}, record: "c1-cp-first", ago: 10 * time.Minute, retries: 1, stamp: true, count: 0},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, 3, true)
			ms, _ := e.rollingControlPlane(3)
			e.setRemediation(tc.spec)
			if tc.record != "" {
				e.recordRemediation(ms[1].Name, tc.record, tc.ago, tc.retries)
			}
			if tc.stamp {
				e.stamp(ms[1].Name, "other")
			}
			e.markUnhealthy(ms[1].Name, true)
			e.mustReconcile()
			if tc.reason != "" {
				if len(e.deleted()) != 0 {
					t.Fatalf("deleted %v", e.deleted())
				}
				e.wantOwnerRemediated(ms[1].Name, tc.reason, tc.text)
				e.wantNoWrite()
				return
			}
			d, ok := e.inProgress()
			if !ok || d.Machine != ms[1].Name || d.RetryCount != tc.count {
				t.Fatalf("in progress %+v, %v; want %s with %d retries", d, ok, ms[1].Name, tc.count)
			}
			wantLastRemediation(t, e.cp(), ms[1].Name, int32(tc.count))
		})
	}
}

// A Machine whose record cannot be read starts a new sequence.
func TestRemediationUnreadableRecord(t *testing.T) {
	e := newEnv(t, 3, true)
	ms, _ := e.rollingControlPlane(3)
	e.setRemediation(controlplanev1.ChalkosControlPlaneRemediationSpec{MaxRetry: ptr.To[int32](0)})
	m := e.machine(ms[1].Name)
	original := m.DeepCopy()
	metav1.SetMetaDataAnnotation(&m.ObjectMeta, controlplanev1.RemediationForAnnotation, "{")
	if err := testClient.Patch(t.Context(), m, client.MergeFrom(original)); err != nil {
		t.Fatal(err)
	}
	e.markUnhealthy(ms[1].Name, true)
	e.mustReconcile()
	if d, ok := e.inProgress(); !ok || d.Machine != ms[1].Name || d.RetryCount != 0 {
		t.Fatalf("in progress %+v, %v; want %s with no retries", d, ok, ms[1].Name)
	}
}

// A retry within retryPeriodSeconds waits until the period ends, writing nothing meanwhile.
func TestRemediationRetryPeriod(t *testing.T) {
	e := newEnv(t, 3, true)
	ms, _ := e.rollingControlPlane(3)
	e.setRemediation(controlplanev1.ChalkosControlPlaneRemediationSpec{RetryPeriodSeconds: ptr.To[int32](600)})
	e.recordRemediation(ms[1].Name, "c1-cp-first", 5*time.Minute, 0)
	e.markUnhealthy(ms[1].Name, true)
	if res := e.mustReconcile(); res.RequeueAfter <= 0 || res.RequeueAfter > 5*time.Minute {
		t.Errorf("requeue after %s, want by the end of the retry period", res.RequeueAfter)
	}
	e.wantOwnerRemediated(ms[1].Name, controlplanev1.MachineRemediationDeferredReason, "retryPeriodSeconds")
	e.wantNoWrite()
	if _, ok := e.inProgress(); ok {
		t.Fatal("a deferred retry recorded a remediation")
	}
	e.clock.Step(5 * time.Minute)
	e.mustReconcile()
	if d, ok := e.inProgress(); !ok || d.RetryCount != 1 {
		t.Fatalf("in progress %+v, %v; want the first retry", d, ok)
	}
}

// The replacement takes the record over as remediation-for, its ChalkosConfig does not, and the
// record in progress goes; lastRemediation follows it.
func TestReplacementRecordsTheRemediation(t *testing.T) {
	e := newEnv(t, 3, true)
	ms, addrs := e.rollingControlPlane(3)
	// The test clock started before the Machines were created; the remediation starts after, as
	// with a real clock, or the Machines would count as its replacement.
	e.clock.SetTime(time.Now())
	e.markUnhealthy(ms[1].Name, true)
	e.mustReconcile()
	record := e.cp().Annotations[controlplanev1.RemediationInProgressAnnotation]
	wantLastRemediation(t, e.cp(), ms[1].Name, 0)
	e.finishRemoval(ms[1].Name, []clusterv1.Machine{ms[0], ms[2]}, addrs)
	e.mustReconcile()
	var repl *clusterv1.Machine
	for _, m := range e.wantMachines(3) {
		if !slices.ContainsFunc(ms, func(o clusterv1.Machine) bool { return o.Name == m.Name }) {
			repl = &m
		}
	}
	if repl == nil {
		t.Fatal("no replacement")
	}
	if got := repl.Annotations[controlplanev1.RemediationForAnnotation]; got != record {
		t.Errorf("the replacement's record %q, want %q", got, record)
	}
	if _, ok := e.config(repl.Name).Annotations[controlplanev1.RemediationForAnnotation]; ok {
		t.Error("the ChalkosConfig carries the record")
	}
	if _, ok := e.inProgress(); ok {
		t.Error("the record in progress stays")
	}
	wantLastRemediation(t, e.cp(), ms[1].Name, 0)
}
