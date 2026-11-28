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

	"google.golang.org/protobuf/proto"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"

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

// A member no Machine owns stays while a Machine is being deleted, is created or joins, while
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
		"a Machine is created": {setup: func(e *env) ([]clusterv1.Machine, map[string]string) {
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
// included; a member without a name is owned only at a peer URL.
func TestOwnsMember(t *testing.T) {
	machine := func(name, addr string) clusterv1.Machine {
		return clusterv1.Machine{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Status:     clusterv1.MachineStatus{Addresses: clusterv1.MachineAddresses{{Type: clusterv1.MachineInternalIP, Address: addr}}},
		}
	}
	s := &scope{machines: []clusterv1.Machine{machine("a", "10.0.0.1")}, deleting: []clusterv1.Machine{machine("d", "10.0.0.4")}}
	for _, tc := range []struct {
		mem  *kubernetesv1.EtcdMember
		want bool
	}{
		{&kubernetesv1.EtcdMember{Name: "a", PeerUrls: []string{"https://10.0.9.9:2380"}}, true},
		{&kubernetesv1.EtcdMember{Name: "renamed", PeerUrls: []string{"https://10.0.0.1:2380"}}, true},
		{&kubernetesv1.EtcdMember{Learner: true, PeerUrls: []string{"https://10.0.0.1:2380"}}, true},
		{&kubernetesv1.EtcdMember{Name: "d"}, true},
		{&kubernetesv1.EtcdMember{Learner: true, PeerUrls: []string{"https://10.0.0.4:2380"}}, true},
		{&kubernetesv1.EtcdMember{Name: "lost", PeerUrls: []string{"https://10.0.9.9:2380"}}, false},
		{&kubernetesv1.EtcdMember{Learner: true, PeerUrls: []string{"https://10.0.9.9:2380"}}, false},
	} {
		if got := s.ownsMember(tc.mem); got != tc.want {
			t.Errorf("ownsMember(%v) = %v, want %v", tc.mem, got, tc.want)
		}
	}
}
