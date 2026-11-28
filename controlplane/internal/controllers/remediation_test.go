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
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"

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

// A stale record of a remediation in progress is cleared: the control plane has its replicas.
func TestStaleRemediationRecordIsCleared(t *testing.T) {
	for name, value := range map[string]string{
		"replicas reached": remediationData{Machine: "c1-cp-gone", Timestamp: metav1.NewTime(time.Now())}.String(),
		"unreadable":       "{",
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, 3, true)
			e.rollingControlPlane(3)
			e.annotate(controlplanev1.RemediationInProgressAnnotation, value)
			e.mustReconcile()
			if _, ok := e.cp().Annotations[controlplanev1.RemediationInProgressAnnotation]; ok {
				t.Error("the stale record stays")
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
