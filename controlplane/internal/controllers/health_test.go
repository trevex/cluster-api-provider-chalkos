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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/conditions"

	kubernetesv1 "github.com/trevex/chalkos/pkg/api/kubernetes/v1"

	controlplanev1 "github.com/trevex/cluster-api-provider-chalkos/controlplane/api/v1alpha1"
	"github.com/trevex/cluster-api-provider-chalkos/pkg/node/nodetest"
)

// setPods sets the static pods the node at addr reports in its status.
func (e *env) setPods(addr string, pods []*kubernetesv1.ControlPlanePod) {
	e.fake.Update(addr, func(n *nodetest.Node) {
		if n.Status == nil {
			n.Status = &kubernetesv1.StatusResponse{}
		}
		n.Status.ControlPlaneStaticPods = pods
	})
}

// wantMachineCondition fails the test unless the Machine name's condition of the type has the
// status and reason and its message holds the text.
func (e *env) wantMachineCondition(name, typ string, status metav1.ConditionStatus, reason, text string) {
	e.t.Helper()
	c := conditions.Get(e.machine(name), typ)
	if c == nil || c.Status != status || c.Reason != reason || !strings.Contains(c.Message, text) {
		e.t.Fatalf("%s of %s = %+v, want %s with the reason %s and %q", typ, name, c, status, reason, text)
	}
}

// The etcd member's condition follows the member the control planes list, by name or, for a
// member without one, by peer URL, with Cluster API's own control plane's messages.
func TestEtcdMemberCondition(t *testing.T) {
	m := &clusterv1.Machine{ObjectMeta: metav1.ObjectMeta{Name: "cp1"}, Status: clusterv1.MachineStatus{
		Addresses: clusterv1.MachineAddresses{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.1"}},
	}}
	peer := etcdPeerURLs(m)
	for name, tc := range map[string]struct {
		installed bool
		members   []*kubernetesv1.EtcdMember
		why       string
		status    metav1.ConditionStatus
		reason    string
		text      string
	}{
		"healthy voter":   {true, []*kubernetesv1.EtcdMember{{Name: "cp1"}}, "", metav1.ConditionTrue, controlplanev1.MachineEtcdMemberHealthyReason, ""},
		"unhealthy":       {true, []*kubernetesv1.EtcdMember{{Name: "cp1", Unhealthy: "context deadline exceeded"}}, "", metav1.ConditionFalse, controlplanev1.MachineEtcdMemberNotHealthyReason, "does not answer"},
		"learner":         {true, []*kubernetesv1.EtcdMember{{Name: "cp1", Learner: true}}, "", metav1.ConditionFalse, controlplanev1.MachineEtcdMemberNotHealthyReason, "Waiting for learner etcd member to be promoted"},
		"unstarted":       {true, []*kubernetesv1.EtcdMember{{Id: 7, Learner: true, PeerUrls: peer}}, "", metav1.ConditionFalse, controlplanev1.MachineEtcdMemberNotHealthyReason, "learner"},
		"no member":       {true, []*kubernetesv1.EtcdMember{{Name: "cp2"}}, "", metav1.ConditionFalse, controlplanev1.MachineEtcdMemberNotHealthyReason, "Etcd doesn't have an etcd member for Node cp1"},
		"not installed":   {false, []*kubernetesv1.EtcdMember{{Name: "cp1"}}, "", metav1.ConditionUnknown, controlplanev1.MachineEtcdMemberInspectionFailedReason, "installed"},
		"members unknown": {true, nil, "no control plane lists etcd's members: cp2: unreachable", metav1.ConditionUnknown, controlplanev1.MachineEtcdMemberInspectionFailedReason, "No control plane lists etcd's members: cp2: unreachable"},
		"neither":         {false, nil, "no control plane lists etcd's members: cp2: unreachable", metav1.ConditionUnknown, controlplanev1.MachineEtcdMemberInspectionFailedReason, "installed"},
	} {
		c := etcdMemberCondition(m, tc.installed, tc.members, tc.why)
		if c.Status != tc.status || c.Reason != tc.reason || !strings.Contains(c.Message, tc.text) || strings.Count(c.Message, "etcd's members") > 1 {
			t.Errorf("%s: %+v; want %s %s with %q", name, c, tc.status, tc.reason, tc.text)
		}
	}
}

// The pod conditions follow the node's status pod by pod, etcd's included.
func TestPodConditions(t *testing.T) {
	bootstrapped := func(pods []*kubernetesv1.ControlPlanePod) *kubernetesv1.StatusResponse {
		return &kubernetesv1.StatusResponse{Phase: kubernetesv1.Phase_PHASE_BOOTSTRAPPED, ControlPlaneStaticPods: pods}
	}
	notReady := currentPods()
	notReady[0].Ready, notReady[0].Message = false, "kube-apiserver is not Ready"
	missing := currentPods()
	missing[3].Image, missing[3].Ready, missing[3].Message = "", false, "etcd has no mirror pod yet"
	stale := bootstrapped(currentPods())
	stale.NodeReady = "Unknown"
	notReadyNode := bootstrapped(currentPods())
	notReadyNode.NodeReady = "False"
	otherImage := currentPods()
	otherImage[0].Image, otherImage[0].Message = "registry.k8s.io/kube-apiserver:v1.0.0", "kube-apiserver runs registry.k8s.io/kube-apiserver:v1.0.0, not the image the node's config names"
	for name, tc := range map[string]struct {
		installed bool
		st        *kubernetesv1.StatusResponse
		err       error
		reasons   [4]string
	}{
		"current":        {true, bootstrapped(currentPods()), nil, [4]string{"Running", "Running", "Running", "Running"}},
		"not Ready":      {true, bootstrapped(notReady), nil, [4]string{"Provisioning", "Running", "Running", "Running"}},
		"no mirror pod":  {true, bootstrapped(missing), nil, [4]string{"Running", "Running", "Running", "DoesNotExist"}},
		"not reported":   {true, bootstrapped(currentPods()[:2]), nil, [4]string{"Running", "Running", "InspectionFailed", "InspectionFailed"}},
		"joining":        {true, &kubernetesv1.StatusResponse{Phase: kubernetesv1.Phase_PHASE_JOINING}, nil, [4]string{"Provisioning", "Provisioning", "Provisioning", "Provisioning"}},
		"no pods read":   {true, bootstrapped(nil), nil, [4]string{"InspectionFailed", "InspectionFailed", "InspectionFailed", "InspectionFailed"}},
		"Node Unknown":   {true, stale, nil, [4]string{"InspectionFailed", "InspectionFailed", "InspectionFailed", "InspectionFailed"}},
		"unreachable":    {true, nil, nodetest.Unreachable("10.0.0.1"), [4]string{"InspectionFailed", "InspectionFailed", "InspectionFailed", "InspectionFailed"}},
		"not installed":  {false, nil, errors.New("not asked"), [4]string{"InspectionFailed", "InspectionFailed", "InspectionFailed", "InspectionFailed"}},
		"older chalkd":   {true, &kubernetesv1.StatusResponse{Phase: kubernetesv1.Phase_PHASE_BOOTSTRAPPED, ControlPlanePodsCurrent: true}, nil, [4]string{"InspectionFailed", "InspectionFailed", "InspectionFailed", "InspectionFailed"}},
		"Node not Ready": {true, notReadyNode, nil, [4]string{"Running", "Running", "Running", "Running"}},
		"another image":  {true, bootstrapped(otherImage), nil, [4]string{"Running", "Running", "Running", "Running"}},
		"left":           {true, &kubernetesv1.StatusResponse{Phase: kubernetesv1.Phase_PHASE_LEFT}, nil, [4]string{"Provisioning", "Provisioning", "Provisioning", "Provisioning"}},
	} {
		got := podConditions(tc.installed, tc.st, tc.err)
		if len(got) != len(podConditionTypes) {
			t.Fatalf("%s: %d conditions, want %d", name, len(got), len(podConditionTypes))
		}
		for i, c := range got {
			if c.Type != podConditionTypes[i].condition || c.Reason != tc.reasons[i] || (c.Status == metav1.ConditionTrue && c.Message != "") {
				t.Errorf("%s: %s = %+v, want the reason %s", name, podConditionTypes[i].condition, c, tc.reasons[i])
			}
		}
	}
}

// Each control plane gets its five health conditions from its node and etcd's members, the
// ChalkosControlPlane the aggregates of Cluster API's own control plane; a pass that finds the same
// writes nothing.
func TestHealthConditions(t *testing.T) {
	e := newEnv(t, 3, true)
	ms, addrs := e.controlPlanes(3)
	if res := e.mustReconcile(); res.RequeueAfter == 0 || res.RequeueAfter > healthInterval {
		t.Errorf("requeue after %s, want by %s", res.RequeueAfter, healthInterval)
	}
	for _, m := range ms {
		for _, typ := range healthConditions {
			if !conditions.IsTrue(e.machine(m.Name), typ) {
				t.Errorf("%s of %s = %+v, want True", typ, m.Name, conditions.Get(e.machine(m.Name), typ))
			}
		}
	}
	wantConditionReason(t, e.cp(), controlplanev1.EtcdClusterHealthyCondition, metav1.ConditionTrue, controlplanev1.EtcdClusterHealthyReason, "")
	wantConditionReason(t, e.cp(), controlplanev1.ControlPlaneComponentsHealthyCondition, metav1.ConditionTrue, controlplanev1.ControlPlaneComponentsHealthyReason, "")
	e.wantNoWrite()

	pods := currentPods()
	pods[0].Ready, pods[0].Message = false, "kube-apiserver is not Ready"
	e.setPods(addrs[ms[1].Name], pods)
	e.setUnhealthy(ms, addrs, ms[2].Name)
	e.fake.Update(addrs[ms[2].Name], func(n *nodetest.Node) { n.Err = nodetest.Unreachable(addrs[ms[2].Name]) })
	e.mustReconcile()
	e.wantMachineCondition(ms[1].Name, controlplanev1.MachineAPIServerPodHealthyCondition, metav1.ConditionFalse, controlplanev1.MachinePodProvisioningReason, "is not Ready")
	e.wantMachineCondition(ms[2].Name, controlplanev1.MachineEtcdMemberHealthyCondition, metav1.ConditionFalse, controlplanev1.MachineEtcdMemberNotHealthyReason, "does not answer")
	e.wantMachineCondition(ms[2].Name, controlplanev1.MachineEtcdPodHealthyCondition, metav1.ConditionUnknown, controlplanev1.MachinePodInspectionFailedReason, "unreachable")
	wantConditionReason(t, e.cp(), controlplanev1.EtcdClusterHealthyCondition, metav1.ConditionFalse, controlplanev1.EtcdClusterNotHealthyReason, "* Machine "+ms[2].Name+":")
	wantConditionReason(t, e.cp(), controlplanev1.ControlPlaneComponentsHealthyCondition, metav1.ConditionFalse, controlplanev1.ControlPlaneComponentsNotHealthyReason, "APIServerPodHealthy: kube-apiserver is not Ready")
	e.wantNoWrite()
}

// Before the control plane is initialized, every health condition waits for it, as with Cluster
// API's own control plane, and no node is asked.
func TestHealthConditionsBeforeInitialization(t *testing.T) {
	const addr = "10.0.0.1"
	e := newEnv(t, 1, true)
	e.mustReconcile()
	m := e.wantMachines(1)[0]
	e.provision(m, addr, kubernetesv1.Phase_PHASE_WAITING)
	var asked atomic.Int32
	e.fake.Update(addr, func(n *nodetest.Node) {
		// A refused bootstrap keeps the control plane from reading the node's status in this pass.
		n.Bootstrap = func() error { return connect.NewError(connect.CodeFailedPrecondition, "not prepared yet") }
		n.KubernetesStatus = func(context.Context) error {
			asked.Add(1)
			return nil
		}
	})
	e.mustReconcile()
	if n := asked.Load(); n != 0 {
		t.Errorf("%d status reads before the control plane is initialized, want none", n)
	}
	for _, typ := range healthConditions {
		e.wantMachineCondition(m.Name, typ, metav1.ConditionUnknown, clusterv1.InspectionFailedReason, "Waiting for Cluster control plane to be initialized")
	}
	wantConditionReason(t, e.cp(), controlplanev1.EtcdClusterHealthyCondition, metav1.ConditionUnknown, controlplanev1.EtcdClusterInspectionFailedReason, "Waiting for Cluster control plane to be initialized")
	wantConditionReason(t, e.cp(), controlplanev1.ControlPlaneComponentsHealthyCondition, metav1.ConditionUnknown, controlplanev1.ControlPlaneComponentsInspectionFailedReason, "Waiting for Cluster control plane to be initialized")
	e.wantNoWrite()
}

// A Cluster without a controlPlaneEndpoint has the aggregates wait for it.
func TestHealthConditionsWithoutEndpoint(t *testing.T) {
	e := newEnv(t, 1, false)
	e.mustReconcile()
	wantConditionReason(t, e.cp(), controlplanev1.EtcdClusterHealthyCondition, metav1.ConditionUnknown, controlplanev1.EtcdClusterInspectionFailedReason, "Waiting for Cluster spec.controlPlaneEndpoint to be set")
	wantConditionReason(t, e.cp(), controlplanev1.ControlPlaneComponentsHealthyCondition, metav1.ConditionUnknown, controlplanev1.ControlPlaneComponentsInspectionFailedReason, "Waiting for Cluster spec.controlPlaneEndpoint to be set")
}

// A joining Machine's learner makes etcd not healthy, as with Cluster API's own control plane, and
// so does a member that is no Machine's. A Machine being deleted reports its deletion.
func TestEtcdClusterHealthy(t *testing.T) {
	e := newEnv(t, 3, true)
	first := e.initialize("10.0.0.1")
	e.mustReconcile()
	second := other(e.wantMachines(2), first.Name)
	e.provision(second, "10.0.0.2", kubernetesv1.Phase_PHASE_JOINING)
	members := []*kubernetesv1.EtcdMember{{Id: 1, Name: first.Name}, {Id: 2, Name: second.Name, Learner: true}}
	e.fake.Update("10.0.0.1", func(n *nodetest.Node) { n.Members = members })
	e.mustReconcile()
	wantConditionReason(t, e.cp(), controlplanev1.EtcdClusterHealthyCondition, metav1.ConditionFalse, controlplanev1.EtcdClusterNotHealthyReason, "Waiting for learner etcd member to be promoted")

	e.fake.Update("10.0.0.1", func(n *nodetest.Node) {
		n.Members = []*kubernetesv1.EtcdMember{{Id: 1, Name: first.Name}, {Id: 9, Name: "lost"}}
	})
	e.mustReconcile()
	wantConditionReason(t, e.cp(), controlplanev1.EtcdClusterHealthyCondition, metav1.ConditionFalse, controlplanev1.EtcdClusterNotHealthyReason, "* Etcd member lost does not have a corresponding Machine")

	e.deleteHeld(second.Name)
	e.mustReconcile()
	for _, typ := range healthConditions {
		e.wantMachineCondition(second.Name, typ, metav1.ConditionFalse, "Deleting", "Machine is deleting")
	}
}

// While no control plane lists etcd's members, every Machine's EtcdMemberHealthy is Unknown and
// EtcdClusterHealthy aggregates them, as with Cluster API's own control plane.
func TestEtcdClusterHealthUnknown(t *testing.T) {
	e := newEnv(t, 1, true)
	m := e.initialize("10.0.0.1")
	e.fake.Update("10.0.0.1", func(n *nodetest.Node) { n.Err = nodetest.Unreachable("10.0.0.1") })
	e.mustReconcile()
	e.wantMachineCondition(m.Name, controlplanev1.MachineEtcdMemberHealthyCondition, metav1.ConditionUnknown, controlplanev1.MachineEtcdMemberInspectionFailedReason, "unreachable")
	// The Machine has no providerID, so its Unknown conditions are no news.
	wantConditionReason(t, e.cp(), controlplanev1.EtcdClusterHealthyCondition, metav1.ConditionTrue, controlplanev1.EtcdClusterHealthyReason, "")
	e.wantNoWrite()
}

// New control-plane Machines carry the readiness gates of Cluster API's own control plane; an
// existing Machine keeps its others and gets each one it lacks in place once its condition was
// inspected, so a node whose image reports no static pods keeps its Ready. A gate once added
// stays.
func TestReadinessGates(t *testing.T) {
	const addr = "10.0.0.1"
	e := newEnv(t, 1, true)
	e.mustReconcile()
	m := e.wantMachines(1)[0]
	if !slices.Equal(m.Spec.ReadinessGates, controlplanev1.MachineReadinessGates) {
		t.Fatalf("readiness gates %v, want %v", m.Spec.ReadinessGates, controlplanev1.MachineReadinessGates)
	}
	m = e.initialize(addr)
	e.setMembers([]clusterv1.Machine{m}, map[string]string{m.Name: addr})
	other := clusterv1.MachineReadinessGate{ConditionType: "example.org/Ready"}
	wantGates := func(types ...string) {
		t.Helper()
		e.mustReconcile()
		e.mustReconcile()
		want := []clusterv1.MachineReadinessGate{other}
		for _, typ := range types {
			want = append(want, clusterv1.MachineReadinessGate{ConditionType: typ})
		}
		if got := e.machine(m.Name).Spec.ReadinessGates; !slices.Equal(got, want) {
			t.Fatalf("readiness gates %v, want %v", got, want)
		}
	}

	// The node's image reports no static pods: the pod conditions are InspectionFailed and get no
	// gate, etcd's member is inspected and gets its gate.
	e.setPods(addr, nil)
	cur := e.machine(m.Name)
	cur.Spec.ReadinessGates = []clusterv1.MachineReadinessGate{other}
	if err := testClient.Update(t.Context(), cur); err != nil {
		t.Fatal(err)
	}
	wantGates(controlplanev1.MachineEtcdMemberHealthyCondition)

	e.setPods(addr, currentPods())
	var all []string
	for _, g := range controlplanev1.MachineReadinessGates {
		if g.ConditionType != controlplanev1.MachineEtcdMemberHealthyCondition {
			all = append(all, g.ConditionType)
		}
	}
	wantGates(append([]string{controlplanev1.MachineEtcdMemberHealthyCondition}, all...)...)

	e.setPods(addr, nil)
	wantGates(append([]string{controlplanev1.MachineEtcdMemberHealthyCondition}, all...)...)
	e.wantNoWrite()
}

// A node in a phase other than joining names it in its pod conditions.
func TestPodConditionsOfPhase(t *testing.T) {
	for phase, text := range map[kubernetesv1.Phase]string{
		kubernetesv1.Phase_PHASE_JOINING:           "Waiting for the Machine to join the cluster",
		kubernetesv1.Phase_PHASE_LEFT:              "left etcd",
		kubernetesv1.Phase_PHASE_ETCD_DATA_MISSING: "lost its etcd data",
		kubernetesv1.Phase_PHASE_JOINED:            "The Machine's node is in phase JOINED",
	} {
		for _, c := range podConditions(true, &kubernetesv1.StatusResponse{Phase: phase}, nil) {
			if c.Status != metav1.ConditionFalse || !strings.Contains(c.Message, text) {
				t.Errorf("%s: %s = %+v, want False with %q", phase, c.Type, c, text)
			}
		}
	}
}

// The control plane reads its nodes' statuses at once: two nodes that each answer only once the
// other was asked both answer.
func TestHealthReadsInParallel(t *testing.T) {
	e := newEnv(t, 3, true)
	ms, addrs := e.controlPlanes(3)
	asked := map[string]chan struct{}{ms[1].Name: make(chan struct{}), ms[2].Name: make(chan struct{})}
	waitFor := func(self, other string) func(context.Context) error {
		var once sync.Once
		return func(ctx context.Context) error {
			once.Do(func() { close(asked[self]) })
			select {
			case <-asked[other]:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	e.fake.Update(addrs[ms[1].Name], func(n *nodetest.Node) { n.KubernetesStatus = waitFor(ms[1].Name, ms[2].Name) })
	e.fake.Update(addrs[ms[2].Name], func(n *nodetest.Node) { n.KubernetesStatus = waitFor(ms[2].Name, ms[1].Name) })
	e.mustReconcile()
	for _, m := range ms {
		e.wantMachineCondition(m.Name, controlplanev1.MachineAPIServerPodHealthyCondition, metav1.ConditionTrue, controlplanev1.MachinePodRunningReason, "")
	}
}

// A node that never answers for its status delays a pass by the read's bound only, reads as
// unreachable, and leaves the other Machines' conditions to their nodes.
func TestHealthOfANodeThatNeverAnswers(t *testing.T) {
	e := newEnv(t, 3, true)
	ms, addrs := e.controlPlanes(3)
	e.r.readTimeoutOverride = 50 * time.Millisecond
	e.fake.Update(addrs[ms[2].Name], func(n *nodetest.Node) {
		n.KubernetesStatus = func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		}
	})
	e.mustReconcile()
	for _, p := range podConditionNames {
		e.wantMachineCondition(ms[2].Name, p, metav1.ConditionUnknown, controlplanev1.MachinePodInspectionFailedReason, "does not answer for its status: unreachable")
		for _, m := range ms[:2] {
			e.wantMachineCondition(m.Name, p, metav1.ConditionTrue, controlplanev1.MachinePodRunningReason, "")
		}
	}
	e.wantMachineCondition(ms[2].Name, controlplanev1.MachineEtcdMemberHealthyCondition, metav1.ConditionTrue, controlplanev1.MachineEtcdMemberHealthyReason, "")
	e.wantNoWrite()
}

// KCP's aggregate groups Machines by message, most first, and ignores an Unknown condition of a
// Machine without a providerID.
func TestAggregateMachineConditions(t *testing.T) {
	machine := func(name, providerID string, status metav1.ConditionStatus, message string) clusterv1.Machine {
		m := clusterv1.Machine{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: clusterv1.MachineSpec{ProviderID: providerID}}
		conditions.Set(&m, metav1.Condition{Type: controlplanev1.MachineEtcdMemberHealthyCondition, Status: status, Reason: "R", Message: message})
		return m
	}
	agg := func(ms ...clusterv1.Machine) metav1.Condition {
		return aggregateMachineConditions(&scope{machines: ms}, []string{controlplanev1.MachineEtcdMemberHealthyCondition}, nil,
			controlplanev1.EtcdClusterHealthyCondition, controlplanev1.EtcdClusterHealthyReason, controlplanev1.EtcdClusterNotHealthyReason,
			controlplanev1.EtcdClusterHealthUnknownReason, "etcd member")
	}
	c := agg(machine("a", "p", metav1.ConditionFalse, "down"), machine("b", "p", metav1.ConditionFalse, "down"), machine("c", "p", metav1.ConditionFalse, "other"))
	if c.Status != metav1.ConditionFalse || c.Message != "* Machines a, b:\n  * EtcdMemberHealthy: down\n* Machine c:\n  * EtcdMemberHealthy: other" {
		t.Errorf("False: %+v", c)
	}
	if c := agg(machine("a", "p", metav1.ConditionUnknown, "unknown"), machine("b", "p", metav1.ConditionTrue, "")); c.Status != metav1.ConditionUnknown || c.Message != "* Machine a:\n  * EtcdMemberHealthy: unknown" {
		t.Errorf("Unknown: %+v", c)
	}
	if c := agg(machine("a", "", metav1.ConditionUnknown, "installing"), machine("b", "p", metav1.ConditionTrue, "")); c.Status != metav1.ConditionTrue {
		t.Errorf("an Unknown condition without a providerID: %+v", c)
	}
	if c := agg(); c.Status != metav1.ConditionUnknown || c.Message != "No Machines reporting etcd member status" {
		t.Errorf("no Machines: %+v", c)
	}
}
