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

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"

	kubernetesv1 "github.com/trevex/chalkos/pkg/api/kubernetes/v1"

	"github.com/trevex/cluster-api-provider-chalkos/pkg/node/nodetest"
)

// orphanMember is an etcd member no Machine owns, as one a lost node left behind.
var orphanMember = &kubernetesv1.EtcdMember{Id: 0x99, Name: "lost", PeerUrls: []string{"https://10.0.9.9:2380"}}

// addMember has every node of ms list mem beside their members.
func (e *env) addMember(ms []clusterv1.Machine, addrs map[string]string, mem *kubernetesv1.EtcdMember) {
	for _, m := range ms {
		e.fake.Update(addrs[m.Name], func(n *nodetest.Node) { n.Members = append(slices.Clone(n.Members), proto.CloneOf(mem)) })
	}
}

// removed are the members removed through any node of ms.
func (e *env) removed(ms []clusterv1.Machine, addrs map[string]string) []string {
	var all []string
	for _, m := range ms {
		n, _ := e.fake.Node(addrs[m.Name])
		all = append(all, n.Removed...)
	}
	return all
}

// drain returns every event rec recorded so far.
func drain(rec *events.FakeRecorder) []string {
	var evs []string
	for ev := nextEvent(rec); ev != ""; ev = nextEvent(rec) {
		evs = append(evs, ev)
	}
	return evs
}

// A member no Machine owns is removed by its ID through a control plane, which names no leader,
// with an event that names it; the members of the Machines stay.
func TestOrphanMemberIsRemoved(t *testing.T) {
	e := newEnv(t, 3, true)
	rec := events.NewFakeRecorder(50)
	e.r.Recorder = rec
	ms, addrs := e.controlPlanes(3)
	e.addMember(ms, addrs, orphanMember)
	e.mustReconcile()
	if got := e.removed(ms, addrs); !slices.Equal(got, []string{"99"}) {
		t.Fatalf("removed %v, want the orphan 99", got)
	}
	if !slices.ContainsFunc(drain(rec), func(ev string) bool { return strings.Contains(ev, "EtcdMemberRemoved") && strings.Contains(ev, "lost") }) {
		t.Error("no event names the removed member")
	}
	n, _ := e.fake.Node(addrs[ms[0].Name])
	if !slices.Equal(n.HandOffTo, []string{""}) {
		t.Errorf("hand-off targets %q, want none named", n.HandOffTo)
	}
	if len(n.Members) != 3 {
		t.Errorf("members %v, want the Machines' three", n.Members)
	}
	e.wantMachines(3)
}

// A reconcile removes one member no Machine owns; the next removes the next.
func TestOrphanMembersAreRemovedOneAtATime(t *testing.T) {
	e := newEnv(t, 3, true)
	ms, addrs := e.controlPlanes(3)
	e.addMember(ms, addrs, orphanMember)
	e.addMember(ms, addrs, &kubernetesv1.EtcdMember{Id: 0x9a, Name: "gone", PeerUrls: []string{"https://10.0.9.10:2380"}})
	e.mustReconcile()
	if got := e.removed(ms, addrs); len(got) != 1 {
		t.Fatalf("removed %v in one reconcile, want one member", got)
	}
	e.mustReconcile()
	if got := e.removed(ms, addrs); len(got) != 2 {
		t.Fatalf("removed %v in two reconciles, want both members", got)
	}
}

// An unhealthy member no Machine owns, as that of a lost node, is removed.
func TestUnhealthyOrphanMemberIsRemoved(t *testing.T) {
	e := newEnv(t, 3, true)
	ms, addrs := e.controlPlanes(3)
	lost := proto.CloneOf(orphanMember)
	lost.Unhealthy = "context deadline exceeded"
	e.addMember(ms, addrs, lost)
	e.mustReconcile()
	if got := e.removed(ms, addrs); !slices.Equal(got, []string{"99"}) {
		t.Fatalf("removed %v, want the unhealthy orphan 99", got)
	}
}

// A member no Machine owns that etcd no longer lists when it is removed is reported as gone.
func TestOrphanMemberGoneMeanwhile(t *testing.T) {
	e := newEnv(t, 3, true)
	rec := events.NewFakeRecorder(50)
	e.r.Recorder = rec
	ms, addrs := e.controlPlanes(3)
	e.addMember(ms, addrs, orphanMember)
	for _, m := range ms {
		e.fake.Update(addrs[m.Name], func(n *nodetest.Node) {
			n.EtcdRemoveMember = func(member string) error {
				return connect.NewError(connect.CodeNotFound, "etcd has no member "+member).WithRemote()
			}
		})
	}
	e.mustReconcile()
	if !slices.ContainsFunc(drain(rec), func(ev string) bool { return strings.Contains(ev, "EtcdMemberRemoved") && strings.Contains(ev, "lost (99)") && strings.Contains(ev, "is gone") }) {
		t.Error("no event reports the member gone")
	}
}

// A reconcile that removes a member creates no Machine; the next one does.
func TestOrphanRemovalIsThePassStep(t *testing.T) {
	e := newEnv(t, 3, true)
	ms, addrs := e.controlPlanes(3)
	e.setReplicas(5)
	e.addMember(ms, addrs, orphanMember)
	e.mustReconcile()
	if got := e.removed(ms, addrs); !slices.Equal(got, []string{"99"}) {
		t.Fatalf("removed %v, want the orphan 99", got)
	}
	e.wantMachines(3)
	e.mustReconcile()
	e.wantMachines(4)
}

// A member no Machine owns stays while a Machine being deleted has already left etcd.
func TestOrphanMemberIsKeptWhileAMachineThatLeftIsDeleted(t *testing.T) {
	e := newEnv(t, 3, true)
	ms, addrs := e.controlPlanes(3)
	e.deleteHeld(ms[2].Name)
	e.setMembers(ms[:2], addrs)
	e.addMember(ms[:2], addrs, orphanMember)
	e.mustReconcile()
	if got := e.removed(ms, addrs); len(got) != 0 {
		t.Errorf("removed %v", got)
	}
}

// A member no Machine owns stays while the control plane is not initialized.
func TestOrphanMemberIsKeptBeforeInitialization(t *testing.T) {
	e := newEnv(t, 3, true)
	ms, addrs := e.controlPlanes(3)
	e.addMember(ms, addrs, orphanMember)
	// The bootstrapped node has not applied the add-ons, so the control plane stays uninitialized.
	cp := e.cp()
	e.setStatus(addrs[cp.Status.BootstrappedMachine], kubernetesv1.Phase_PHASE_BOOTSTRAPPED, false)
	cp.Status.Initialization.ControlPlaneInitialized = nil
	if err := testClient.Status().Update(e.t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	e.mustReconcile()
	if ptr.Deref(e.cp().Status.Initialization.ControlPlaneInitialized, false) {
		t.Fatal("the control plane is initialized")
	}
	if got := e.removed(ms, addrs); len(got) != 0 {
		t.Errorf("removed %v", got)
	}
}

// A member no Machine owns stays while a Machine is being deleted, has not joined or joins, while
// the members left would not be one healthy voter per Machine or no quorum, and a member without a
// name or at a Machine's peer URL is never removed. A pass that waits writes nothing.
func TestOrphanMemberIsKept(t *testing.T) {
	for name, tc := range map[string]struct {
		setup func(e *env) ([]clusterv1.Machine, map[string]string)
		// stable is set when a waiting pass writes nothing.
		stable bool
	}{
		"a Machine is being deleted": {setup: func(e *env) ([]clusterv1.Machine, map[string]string) {
			ms, addrs := e.controlPlanes(3)
			e.addMember(ms, addrs, orphanMember)
			e.deleteHeld(ms[2].Name)
			return ms, addrs
		}},
		"a Machine created earlier has not joined": {setup: func(e *env) ([]clusterv1.Machine, map[string]string) {
			ms, addrs := e.controlPlanes(3)
			e.setReplicas(5)
			e.mustReconcile()
			e.wantMachines(4)
			e.addMember(ms, addrs, orphanMember)
			return ms, addrs
		}},
		"a Machine joins": {setup: func(e *env) ([]clusterv1.Machine, map[string]string) {
			ms, addrs := e.controlPlanes(3)
			e.addMember(ms, addrs, orphanMember)
			e.setStatus(addrs[ms[2].Name], kubernetesv1.Phase_PHASE_JOINING, false)
			return ms, addrs
		}, stable: true},
		"another member is unhealthy": {setup: func(e *env) ([]clusterv1.Machine, map[string]string) {
			ms, addrs := e.controlPlanes(3)
			e.setUnhealthy(ms, addrs, ms[1].Name)
			e.addMember(ms, addrs, orphanMember)
			return ms, addrs
		}, stable: true},
		"no quorum would be left": {setup: func(e *env) ([]clusterv1.Machine, map[string]string) {
			e.setReplicas(1)
			ms, addrs := e.controlPlanes(1)
			e.addMember(ms, addrs, orphanMember)
			return ms, addrs
		}, stable: true},
		"no name": {setup: func(e *env) ([]clusterv1.Machine, map[string]string) {
			ms, addrs := e.controlPlanes(3)
			e.addMember(ms, addrs, &kubernetesv1.EtcdMember{Id: 0x98, Learner: true, PeerUrls: []string{"https://10.0.9.8:2380"}})
			return ms, addrs
		}, stable: true},
		"a Machine's peer URL": {setup: func(e *env) ([]clusterv1.Machine, map[string]string) {
			ms, addrs := e.controlPlanes(3)
			e.addMember(ms, addrs, &kubernetesv1.EtcdMember{Id: 0x97, Name: "renamed", PeerUrls: []string{"https://" + addrs[ms[1].Name] + ":2380"}})
			return ms, addrs
		}, stable: true},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, 3, true)
			ms, addrs := tc.setup(e)
			e.mustReconcile()
			if tc.stable {
				e.wantNoWrite()
			}
			if got := e.removed(ms, addrs); len(got) != 0 {
				t.Errorf("removed %v", got)
			}
		})
	}
}

// A Machine owns a member of its name or at one of its peer URLs, a Machine being deleted
// included, at an IPv6 address or at any address of a dual-stack Machine; a member without a name
// is owned only at a peer URL.
func TestOwnsMember(t *testing.T) {
	machine := func(name string, addrs ...string) clusterv1.Machine {
		m := clusterv1.Machine{ObjectMeta: metav1.ObjectMeta{Name: name}}
		for _, a := range addrs {
			m.Status.Addresses = append(m.Status.Addresses, clusterv1.MachineAddress{Type: clusterv1.MachineInternalIP, Address: a})
		}
		return m
	}
	s := &scope{
		machines: []clusterv1.Machine{machine("a", "10.0.0.1"), machine("six", "fd00::1"), machine("dual", "10.0.0.5", "fd00::5")},
		deleting: []clusterv1.Machine{machine("d", "10.0.0.4")},
	}
	for _, tc := range []struct {
		mem  *kubernetesv1.EtcdMember
		want bool
	}{
		{&kubernetesv1.EtcdMember{Name: "a", PeerUrls: []string{"https://10.0.9.9:2380"}}, true},
		{&kubernetesv1.EtcdMember{Name: "renamed", PeerUrls: []string{"https://10.0.0.1:2380"}}, true},
		{&kubernetesv1.EtcdMember{Learner: true, PeerUrls: []string{"https://10.0.0.1:2380"}}, true},
		{&kubernetesv1.EtcdMember{Name: "d"}, true},
		{&kubernetesv1.EtcdMember{Learner: true, PeerUrls: []string{"https://10.0.0.4:2380"}}, true},
		{&kubernetesv1.EtcdMember{Name: "renamed", PeerUrls: []string{"https://[fd00::1]:2380"}}, true},
		{&kubernetesv1.EtcdMember{Learner: true, PeerUrls: []string{"https://[fd00::5]:2380"}}, true},
		{&kubernetesv1.EtcdMember{Name: "renamed", PeerUrls: []string{"https://10.0.0.5:2380"}}, true},
		{&kubernetesv1.EtcdMember{Name: "lost", PeerUrls: []string{"https://[fd00::9]:2380"}}, false},
		{&kubernetesv1.EtcdMember{Name: "lost", PeerUrls: []string{"https://10.0.9.9:2380"}}, false},
		{&kubernetesv1.EtcdMember{Learner: true, PeerUrls: []string{"https://10.0.9.9:2380"}}, false},
	} {
		if got := s.ownsMember(tc.mem); got != tc.want {
			t.Errorf("ownsMember(%v) = %v, want %v", tc.mem, got, tc.want)
		}
	}
}
