//go:build e2e_ha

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

package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/conditions"

	chalkosclient "github.com/trevex/chalkos/pkg/client"

	controlplanev1 "github.com/trevex/cluster-api-provider-chalkos/controlplane/api/v1alpha1"
	"github.com/trevex/cluster-api-provider-chalkos/pkg/node"
)

// controlPlaneLabel is the label chalkd's approver sets on the Node of every control plane.
const controlPlaneLabel = "node-role.kubernetes.io/control-plane"

// TestHA scales the lab's control plane 1 → 3, checks that a change of a fixed field is refused,
// scales the workers away, rotates the OS CA with a pause, remediates a control plane whose VM
// stops, rolls the control plane with maxSurge 1 and with maxSurge 0, and scales it back to one.
// Each step waits until the Machines' nodes are Ready and etcd lists one healthy member per control
// plane, and the removed control planes are revoked, oldest first, their Nodes gone. It needs about
// 12 GiB for its VMs at the peak: four control planes while a roll surges.
func TestHA(t *testing.T) {
	l := newLab(t)
	ctx := t.Context()
	start := time.Now()
	clusterKey := client.ObjectKey{Namespace: namespace, Name: clusterName}

	l.createCluster(ctx)
	l.waitForMachinesReady(ctx, 2, 20*time.Minute)
	t.Logf("one control plane and one worker are Ready after %s", since(start))

	// 1. Three control planes join, each an etcd voter.
	l.scaleControlPlane(ctx, 3)
	l.waitForMachinesReady(ctx, 4, 30*time.Minute)
	cps, err := l.machinesOf(ctx, true)
	if err != nil || len(cps) != 3 {
		t.Fatalf("%d control-plane Machines, %v", len(cps), err)
	}
	oldestFirst := sortedByCreation(cps)
	l.wantMembers(ctx, oldestFirst)
	l.checkHooks(ctx)
	t.Logf("three control planes after %s", since(start))

	// 2. A change of the Cluster's domain, a field every node holds alike, is refused against the
	// released image's schema and creates no Machine; reverting it lifts the hold.
	l.checkFixedFieldRefused(ctx)

	// 3. The workers go, so that a roll's fourth control plane fits the runner.
	l.scaleWorkers(ctx, 0)
	l.waitFor(ctx, "no worker Machine", 15*time.Minute, func(ctx context.Context) (bool, string, error) {
		ms, err := l.machinesOf(ctx, false)
		return err == nil && len(ms) == 0, fmt.Sprintf("%d worker Machines", len(ms)), err
	})

	// 3b. The OS CA rotates at three control planes, pausing after its accept phase until proceed is
	// raised; the remediation and the rolls below run on the rotated trust.
	l.rotateOSCA(ctx, oldestFirst)

	// 4. A MachineHealthCheck remediates the control plane whose VM stops.
	l.remediate(ctx)

	// 5. rollout.after replaces the three control planes oldest first, with maxSurge 1 and then 0.
	l.roll(ctx, 1)
	l.roll(ctx, 0)
	if cps, err = l.machinesOf(ctx, true); err != nil || len(cps) != 3 {
		t.Fatalf("%d control-plane Machines after the rolls, %v", len(cps), err)
	}
	oldestFirst = sortedByCreation(cps)

	// 6. The control plane scales back to one, removing the oldest Machine first, then the next.
	scaled := time.Now()
	l.scaleControlPlane(ctx, 1)
	l.waitFor(ctx, "one control-plane Machine", 30*time.Minute, func(ctx context.Context) (bool, string, error) {
		ms, err := l.machinesOf(ctx, true)
		if err != nil {
			return false, "", err
		}
		if err := deletedOldestFirst(oldestFirst, ms); err != nil {
			return false, "", err
		}
		var cp controlplanev1.ChalkosControlPlane
		if err := l.c.Get(ctx, clusterKey, &cp); err != nil {
			return false, "", err
		}
		return len(ms) == 1, fmt.Sprintf("%d control-plane Machines; %s", len(ms), conditionsSummary(cp.Status.Conditions, controlplanev1.ScalingDownCondition)), nil
	})
	left, err := l.machinesOf(ctx, true)
	if err != nil || len(left) != 1 || left[0].Name != oldestFirst[2].Name {
		t.Fatalf("the control planes left are %v (%v), want the newest %s", machineNames(left), err, oldestFirst[2].Name)
	}
	for _, gone := range oldestFirst[:2] {
		l.checkRemoved(ctx, gone.Name, left[0].Name)
	}
	l.wantMembers(ctx, left)
	l.checkHooks(ctx)

	// 7. The control plane's Node carries the control-plane label.
	c, state, err := l.workloadClient(ctx)
	if c == nil {
		t.Fatalf("the workload cluster: %s %v", state, err)
	}
	n := &corev1.Node{}
	if err := c.Get(ctx, client.ObjectKey{Name: left[0].Name}, n); err != nil {
		t.Fatal(err)
	}
	if _, ok := n.Labels[controlPlaneLabel]; !ok {
		t.Errorf("the control plane's Node has the labels %v, want %s among them", n.Labels, controlPlaneLabel)
	}
	t.Logf("the control plane scaled 3 → 1 in %s; back to one control plane after %s", since(scaled), since(start))
}

// checkFixedFieldRefused sets the domain of the Cluster document in the ChalkosControlPlane's
// spec.files, a field every node of the cluster holds alike, and waits until RollingOut is True
// with the reason FixedFieldChanged while no Machine is created or deleted; then it reverts the
// change and waits until RollingOut is NotRollingOut again.
func (l *lab) checkFixedFieldRefused(ctx context.Context) {
	l.t.Helper()
	key := client.ObjectKey{Namespace: namespace, Name: clusterName}
	before, err := l.machinesOf(ctx, true)
	if err != nil {
		l.t.Fatal(err)
	}
	cp := &controlplanev1.ChalkosControlPlane{}
	if err := l.c.Get(ctx, key, cp); err != nil {
		l.t.Fatal(err)
	}
	original := cp.DeepCopy()
	changed := false
	for i, f := range cp.Spec.Files {
		var doc map[string]any
		if err := json.Unmarshal(f.Raw, &doc); err != nil {
			l.t.Fatal(err)
		}
		spec, ok := doc["spec"].(map[string]any)
		if doc["kind"] != "Cluster" || !ok {
			continue
		}
		spec["domain"] = "changed.example"
		raw, err := json.Marshal(doc)
		if err != nil {
			l.t.Fatal(err)
		}
		cp.Spec.Files[i] = runtime.RawExtension{Raw: raw}
		changed = true
	}
	if !changed {
		l.t.Fatal("the ChalkosControlPlane's files hold no Cluster document")
	}
	if err := l.c.Patch(ctx, cp, client.MergeFrom(original)); err != nil {
		l.t.Fatal(err)
	}
	l.waitFor(ctx, "the change of the Cluster's domain to be refused", 5*time.Minute, func(ctx context.Context) (bool, string, error) {
		ms, err := l.machinesOf(ctx, true)
		if err != nil {
			return false, "", err
		}
		if len(ms) != len(before) {
			return false, "", fmt.Errorf("%d control-plane Machines while a fixed field's change is held, want %d", len(ms), len(before))
		}
		c, err := l.rollingOut(ctx)
		if err != nil || c == nil {
			return false, "no RollingOut condition yet", err
		}
		return c.Status == metav1.ConditionTrue && c.Reason == controlplanev1.FixedFieldChangedReason && strings.Contains(c.Message, "spec.domain"),
			fmt.Sprintf("RollingOut %s %s: %s", c.Status, c.Reason, c.Message), nil
	})
	if err := l.c.Get(ctx, key, cp); err != nil {
		l.t.Fatal(err)
	}
	reverted := cp.DeepCopy()
	reverted.Spec.Files = original.Spec.Files
	if err := l.c.Patch(ctx, reverted, client.MergeFrom(cp)); err != nil {
		l.t.Fatal(err)
	}
	l.waitFor(ctx, "the hold to be lifted", 5*time.Minute, func(ctx context.Context) (bool, string, error) {
		c, err := l.rollingOut(ctx)
		if err != nil || c == nil {
			return false, "no RollingOut condition", err
		}
		return c.Reason == controlplanev1.NotRollingOutReason, fmt.Sprintf("RollingOut %s %s: %s", c.Status, c.Reason, c.Message), nil
	})
}

// virtualMachine is KubeVirt's VirtualMachine, read unstructured.
var virtualMachine = schema.GroupVersionKind{Group: "kubevirt.io", Version: "v1", Kind: "VirtualMachine"}

// remediate applies a MachineHealthCheck to the control planes that remediates a Machine whose etcd
// member is not healthy for ten minutes, stops the VM of the oldest of the three control planes,
// and waits until its Machine is gone and a replacement joined. EtcdMemberHealthy must turn False
// on the stopped Machine before it is deleted. Its etcd member must be gone, which only a peer can
// remove while its VM is stopped, and its Node gone and revoked. The replacement must carry the
// readiness gates, all five health conditions True, and the record of the remediation, as
// status.lastRemediation does. The MachineHealthCheck is deleted after, so that it does not act
// on the rolls.
func (l *lab) remediate(ctx context.Context) {
	l.t.Helper()
	start := time.Now()
	cps, err := l.machinesOf(ctx, true)
	if err != nil || len(cps) != 3 {
		l.t.Fatalf("%d control-plane Machines before the remediation, %v", len(cps), err)
	}
	stopped := sortedByCreation(cps)[0]
	// The timeout of EtcdMemberHealthy outlasts a replacement's join, during which its member is
	// missing or a learner.
	mhc := &clusterv1.MachineHealthCheck{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: clusterName + "-control-plane"},
		Spec: clusterv1.MachineHealthCheckSpec{
			ClusterName: clusterName,
			Selector:    metav1.LabelSelector{MatchLabels: map[string]string{clusterv1.MachineControlPlaneNameLabel: clusterName}},
			Checks: clusterv1.MachineHealthCheckChecks{
				NodeStartupTimeoutSeconds: ptr.To[int32](1800),
				UnhealthyNodeConditions: []clusterv1.UnhealthyNodeCondition{
					{Type: corev1.NodeReady, Status: corev1.ConditionUnknown, TimeoutSeconds: ptr.To[int32](900)},
				},
				UnhealthyMachineConditions: []clusterv1.UnhealthyMachineCondition{
					{Type: controlplanev1.MachineEtcdMemberHealthyCondition, Status: metav1.ConditionFalse, TimeoutSeconds: ptr.To[int32](600)},
				},
			},
		},
	}
	if err := l.c.Create(ctx, mhc); err != nil {
		l.t.Fatal(err)
	}
	defer func() {
		if err := l.c.Delete(context.WithoutCancel(ctx), mhc); err != nil && !apierrors.IsNotFound(err) {
			l.t.Errorf("deleting the MachineHealthCheck: %v", err)
		}
	}()
	l.stopVM(ctx, stopped.Name)

	sawFalse := false
	l.waitFor(ctx, "the stopped control plane to be remediated", 30*time.Minute, func(ctx context.Context) (bool, string, error) {
		m := &clusterv1.Machine{}
		switch err := l.c.Get(ctx, client.ObjectKeyFromObject(&stopped), m); {
		case apierrors.IsNotFound(err) && sawFalse:
			return true, "", nil
		case apierrors.IsNotFound(err):
			return false, "", fmt.Errorf("the Machine %s went before its EtcdMemberHealthy turned False", stopped.Name)
		case err != nil:
			return false, "", err
		}
		if c := meta.FindStatusCondition(m.Status.Conditions, controlplanev1.MachineEtcdMemberHealthyCondition); m.DeletionTimestamp.IsZero() && c != nil && c.Status == metav1.ConditionFalse {
			sawFalse = true
		}
		if !m.DeletionTimestamp.IsZero() && !sawFalse {
			return false, "", fmt.Errorf("the Machine %s is deleted before its EtcdMemberHealthy turned False", stopped.Name)
		}
		return false, conditionsSummary(m.Status.Conditions, controlplanev1.MachineEtcdMemberHealthyCondition,
			clusterv1.MachineHealthCheckSucceededCondition, clusterv1.MachineOwnerRemediatedCondition), nil
	})
	after := sortedByCreation(l.waitForMachinesReady(ctx, 3, 30*time.Minute))
	var repl *clusterv1.Machine
	for i := range after {
		if !slices.ContainsFunc(cps, func(c clusterv1.Machine) bool { return c.Name == after[i].Name }) {
			repl = &after[i]
		}
	}
	if repl == nil {
		l.t.Fatalf("no replacement among %v", machineNames(after))
	}
	if record := repl.Annotations[controlplanev1.RemediationForAnnotation]; !strings.Contains(record, stopped.Name) {
		l.t.Errorf("the replacement %s records %q, want the remediation of %s", repl.Name, record, stopped.Name)
	}
	for _, g := range controlplanev1.MachineReadinessGates {
		if !slices.Contains(repl.Spec.ReadinessGates, g) {
			l.t.Errorf("the replacement's readiness gates %v lack %s", repl.Spec.ReadinessGates, g.ConditionType)
		}
	}
	// The control plane reads the health once a minute.
	health := []string{controlplanev1.MachineEtcdMemberHealthyCondition, controlplanev1.MachineEtcdPodHealthyCondition,
		controlplanev1.MachineAPIServerPodHealthyCondition, controlplanev1.MachineControllerManagerPodHealthyCondition,
		controlplanev1.MachineSchedulerPodHealthyCondition}
	l.waitFor(ctx, "the replacement's health conditions to be True", 5*time.Minute, func(ctx context.Context) (bool, string, error) {
		m := &clusterv1.Machine{}
		if err := l.c.Get(ctx, client.ObjectKeyFromObject(repl), m); err != nil {
			return false, "", err
		}
		done := !slices.ContainsFunc(health, func(typ string) bool {
			c := meta.FindStatusCondition(m.Status.Conditions, typ)
			return c == nil || c.Status != metav1.ConditionTrue
		})
		return done, conditionsSummary(m.Status.Conditions, health...), nil
	})
	cp := &controlplanev1.ChalkosControlPlane{}
	if err := l.c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: clusterName}, cp); err != nil {
		l.t.Fatal(err)
	}
	if cp.Status.LastRemediation.Machine != stopped.Name {
		l.t.Errorf("lastRemediation %+v, want %s", cp.Status.LastRemediation, stopped.Name)
	}
	// etcd lists exactly the three Machines left, so the stopped Machine's member is gone: its node
	// could not leave, so a peer removed it.
	l.wantMembers(ctx, after)
	l.checkRemoved(ctx, stopped.Name, after[0].Name)
	l.checkHooks(ctx)
	l.t.Logf("remediated the stopped control plane %s in %s", stopped.Name, since(start))
}

// stopVM stops the KubeVirt VM of the Machine, which CAPK names after it, by setting its
// runStrategy to Halted, or with virtctl stop when that patch fails, and waits until KubeVirt
// reports the VM stopped. CAPK creates a VM only while it has none, so it leaves the runStrategy
// alone.
func (l *lab) stopVM(ctx context.Context, name string) {
	l.t.Helper()
	vm := &unstructured.Unstructured{}
	vm.SetGroupVersionKind(virtualMachine)
	vm.SetNamespace(namespace)
	vm.SetName(name)
	if err := l.c.Patch(ctx, vm, client.RawPatch(types.MergePatchType, []byte(`{"spec":{"runStrategy":"Halted"}}`))); err != nil {
		l.t.Logf("setting the runStrategy of the VM %s failed (%v); stopping it with virtctl", name, err)
		if out, err := l.run(ctx, "virtctl", "stop", "-n", namespace, name); err != nil {
			l.t.Fatalf("stopping the VM %s: %v: %s", name, err, out)
		}
	}
	l.waitFor(ctx, "the VM "+name+" to stop", 5*time.Minute, func(ctx context.Context) (bool, string, error) {
		if err := l.c.Get(ctx, client.ObjectKeyFromObject(vm), vm); err != nil {
			return false, "", err
		}
		status, _, _ := unstructured.NestedString(vm.Object, "status", "printableStatus")
		return status == "Stopped", "the VM is " + status, nil
	})
	l.t.Logf("stopped the VM of the control plane %s", name)
}

// roll sets spec.rollout.after to now and maxSurge, and waits until each of the three
// control-plane Machines is replaced, oldest first, by Machines whose nodes are Ready. At every
// poll the control plane has at most three Machines plus maxSurge, being deleted included, and
// etcd at least two healthy voting members whenever a control plane lists them. Each replaced
// Machine's Node is gone and revoked.
func (l *lab) roll(ctx context.Context, maxSurge int32) {
	l.t.Helper()
	start := time.Now()
	key := client.ObjectKey{Namespace: namespace, Name: clusterName}
	before, err := l.machinesOf(ctx, true)
	if err != nil || len(before) != 3 {
		l.t.Fatalf("%d control-plane Machines before the roll, %v", len(before), err)
	}
	oldestFirst := sortedByCreation(before)
	cp := &controlplanev1.ChalkosControlPlane{}
	if err := l.c.Get(ctx, key, cp); err != nil {
		l.t.Fatal(err)
	}
	original := cp.DeepCopy()
	cp.Spec.Rollout.After = metav1.Now()
	cp.Spec.Rollout.Strategy.RollingUpdate.MaxSurge = ptr.To(maxSurge)
	if err := l.c.Patch(ctx, cp, client.MergeFrom(original)); err != nil {
		l.t.Fatal(err)
	}
	most := 3 + int(maxSurge)
	l.waitFor(ctx, fmt.Sprintf("the control plane to roll with maxSurge %d", maxSurge), 75*time.Minute, func(ctx context.Context) (bool, string, error) {
		ms, err := l.machinesOf(ctx, true)
		if err != nil {
			return false, "", err
		}
		if len(ms) > most {
			return false, "", fmt.Errorf("%d control-plane Machines, more than %d", len(ms), most)
		}
		if err := deletedOldestFirst(oldestFirst, ms); err != nil {
			return false, "", err
		}
		voters, members, verr := l.healthyVoters(ctx, ms)
		if verr == nil && voters < 2 {
			return false, "", fmt.Errorf("etcd has %d healthy voting members: %s", voters, members)
		}
		c, err := l.rollingOut(ctx)
		if err != nil {
			return false, "", err
		}
		replaced := !slices.ContainsFunc(ms, func(m clusterv1.Machine) bool {
			return slices.ContainsFunc(oldestFirst, func(o clusterv1.Machine) bool { return o.Name == m.Name })
		})
		done := replaced && len(ms) == 3 && c != nil && c.Reason == controlplanev1.NotRollingOutReason
		state := fmt.Sprintf("%d control-plane Machines; etcd: %s", len(ms), members)
		if c != nil {
			state += fmt.Sprintf("; RollingOut %s %s: %s", c.Status, c.Reason, c.Message)
		}
		return done, state, nil
	})
	after := sortedByCreation(l.waitForMachinesReady(ctx, 3, 15*time.Minute))
	for _, gone := range oldestFirst {
		l.checkRemoved(ctx, gone.Name, after[0].Name)
	}
	l.wantMembers(ctx, after)
	l.checkHooks(ctx)
	l.t.Logf("rolled the control plane with maxSurge %d in %s", maxSurge, since(start))
}

// healthyVoters counts etcd's healthy voting members, as the oldest control-plane Machine of ms
// that is not being deleted and answers lists them, and describes the members.
func (l *lab) healthyVoters(ctx context.Context, ms []clusterv1.Machine) (int, string, error) {
	sec, err := l.secrets(ctx)
	if err != nil {
		return 0, "", err
	}
	var tried []string
	for _, m := range sortedByCreation(ms) {
		if !m.DeletionTimestamp.IsZero() {
			continue
		}
		addr, err := l.chalkdAddr(ctx, m.Name)
		if err != nil {
			return 0, "", err
		}
		callCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		members, err := node.New().EtcdMembers(callCtx, addr, sec, m.Name)
		cancel()
		if err != nil {
			tried = append(tried, fmt.Sprintf("%s: %v", m.Name, err))
			continue
		}
		voters := 0
		var state []string
		for _, mem := range members {
			state = append(state, fmt.Sprintf("%s learner=%v unhealthy=%q", mem.GetName(), mem.GetLearner(), mem.GetUnhealthy()))
			if !mem.GetLearner() && mem.GetUnhealthy() == "" {
				voters++
			}
		}
		return voters, strings.Join(state, ", "), nil
	}
	return 0, strings.Join(tried, "; "), errors.New("no control plane lists etcd's members")
}

// rollingOut is the ChalkosControlPlane's RollingOut condition; nil before it has one.
func (l *lab) rollingOut(ctx context.Context) (*metav1.Condition, error) {
	cp := &controlplanev1.ChalkosControlPlane{}
	if err := l.c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: clusterName}, cp); err != nil {
		return nil, err
	}
	return meta.FindStatusCondition(cp.Status.Conditions, controlplanev1.RollingOutCondition), nil
}

// scaleControlPlane sets the replicas of the ChalkosControlPlane lab. Below three replicas it also
// sets maxSurge back to its default of 1, since the API refuses maxSurge 0 with fewer than three.
func (l *lab) scaleControlPlane(ctx context.Context, n int32) {
	l.t.Helper()
	cp := &controlplanev1.ChalkosControlPlane{}
	if err := l.c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: clusterName}, cp); err != nil {
		l.t.Fatal(err)
	}
	original := cp.DeepCopy()
	cp.Spec.Replicas = ptr.To(n)
	if n < 3 {
		cp.Spec.Rollout.Strategy.RollingUpdate.MaxSurge = nil
	}
	if err := l.c.Patch(ctx, cp, client.MergeFrom(original)); err != nil {
		l.t.Fatal(err)
	}
}

// wantMembers waits until etcd lists one healthy voting member per control-plane Machine, as the
// first of them sees it.
func (l *lab) wantMembers(ctx context.Context, cps []clusterv1.Machine) {
	l.t.Helper()
	l.waitFor(ctx, fmt.Sprintf("etcd to list %d healthy members", len(cps)), 5*time.Minute, func(ctx context.Context) (bool, string, error) {
		sec, err := l.secrets(ctx)
		if err != nil {
			return false, "", err
		}
		addr, err := l.chalkdAddr(ctx, cps[0].Name)
		if err != nil {
			return false, "", err
		}
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		members, err := node.New().EtcdMembers(ctx, addr, sec, cps[0].Name)
		if err != nil {
			return false, fmt.Sprintf("the etcd members of %s: %v", cps[0].Name, err), nil
		}
		var state []string
		healthy := 0
		for _, m := range members {
			state = append(state, fmt.Sprintf("%s learner=%v unhealthy=%q", m.GetName(), m.GetLearner(), m.GetUnhealthy()))
			if !m.GetLearner() && m.GetUnhealthy() == "" && slices.ContainsFunc(cps, func(cp clusterv1.Machine) bool { return cp.Name == m.GetName() }) {
				healthy++
			}
		}
		return len(members) == len(cps) && healthy == len(cps), strings.Join(state, "; "), nil
	})
}

// sortedByCreation is a copy of the Machines, oldest first, and by name among Machines made in
// the same second.
func sortedByCreation(ms []clusterv1.Machine) []clusterv1.Machine {
	return slices.SortedFunc(slices.Values(ms), func(a, b clusterv1.Machine) int {
		if c := a.CreationTimestamp.Compare(b.CreationTimestamp.Time); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
}

// deletedOldestFirst fails when a Machine of oldestFirst is being deleted or gone, among the
// Machines that exist now, while an older one exists and is not being deleted.
func deletedOldestFirst(oldestFirst, now []clusterv1.Machine) error {
	kept := ""
	for _, m := range oldestFirst {
		i := slices.IndexFunc(now, func(n clusterv1.Machine) bool { return n.Name == m.Name })
		switch removing := i < 0 || !now[i].DeletionTimestamp.IsZero(); {
		case !removing && kept == "":
			kept = m.Name
		case removing && kept != "":
			return fmt.Errorf("the Machine %s is removed before the older %s", m.Name, kept)
		}
	}
	return nil
}

// machineNames are the Machines' names.
func machineNames(ms []clusterv1.Machine) []string {
	var names []string
	for _, m := range ms {
		names = append(names, m.Name)
	}
	return names
}

// rotateOSCA rotates the OS CA with proceed accept, checks that the rotation pauses once every node
// trusts the new OS CA beside the old one and switches nothing yet, raises proceed to finish and
// waits for the end. The secrets then hold the new OS CA alone, and the provider and the test still
// reach every control plane with admin certificates of it: each trusts the new OS CA alone, etcd
// lists the three members healthy and the control plane stays available.
func (l *lab) rotateOSCA(ctx context.Context, cps []clusterv1.Machine) {
	l.t.Helper()
	const id = "e2e-os-ca"
	before, err := l.secrets(ctx)
	if err != nil {
		l.t.Fatal(err)
	}
	start := time.Now()
	l.rotate(ctx, id, controlplanev1.RotateOSCA, controlplanev1.ProceedAccept)
	cp := l.waitForRotation(ctx, "the rotation of the OS CA to pause after its accept phase", 30*time.Minute, func(cp *controlplanev1.ChalkosControlPlane) bool {
		c := meta.FindStatusCondition(cp.Status.Conditions, controlplanev1.RotatingCondition)
		return c != nil && c.Reason == controlplanev1.RotationWaitingForProceedReason || rotated(id)(cp)
	})
	if r := cp.Status.Rotation; r == nil || r.ID != id || r.Phase != controlplanev1.RotationPhaseAccept || !ptr.Deref(r.Applied, false) || !strings.Contains(r.WaitingFor, "switch") {
		l.t.Fatalf("status.rotation at the pause: %+v", r)
	}
	mid, err := l.secrets(ctx)
	if err != nil {
		l.t.Fatal(err)
	}
	if mid.OSCA.Certificate != before.OSCA.Certificate || len(mid.Accepted.OSCA) != 1 {
		l.t.Fatalf("at the pause after the accept phase the OS CA switched (%v) and %d OS CAs are accepted besides it, want 1",
			mid.OSCA.Certificate != before.OSCA.Certificate, len(mid.Accepted.OSCA))
	}
	l.t.Logf("the rotation of the OS CA paused after its accept phase in %s", since(start))

	l.rotate(ctx, id, controlplanev1.RotateOSCA, controlplanev1.ProceedFinish)
	l.waitForRotation(ctx, "the rotation of the OS CA to finish", 45*time.Minute, rotated(id))
	after, err := l.secrets(ctx)
	if err != nil {
		l.t.Fatal(err)
	}
	if after.Rotation != nil || after.OSCA.Certificate == before.OSCA.Certificate || len(after.Accepted.OSCA) != 0 {
		l.t.Fatalf("after the rotation the secrets record the rotation %v, a new OS CA %v and %d accepted ones",
			after.Rotation, after.OSCA.Certificate != before.OSCA.Certificate, len(after.Accepted.OSCA))
	}
	// The test reads every node, and wantMembers etcd, with admin certificates of the new OS CA
	// alone, which the nodes accept only once they trust it.
	for _, m := range cps {
		l.waitForTrustAlone(ctx, m.Name, chalkosclient.NameOSCA, after.OSCA.Certificate)
	}
	l.wantMembers(ctx, cps)
	l.waitFor(ctx, "the control plane to be available and etcd healthy", 10*time.Minute, func(ctx context.Context) (bool, string, error) {
		if err := l.c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: clusterName}, cp); err != nil {
			return false, "", err
		}
		return conditions.IsTrue(cp, controlplanev1.AvailableCondition) && conditions.IsTrue(cp, controlplanev1.EtcdClusterHealthyCondition),
			conditionsSummary(cp.Status.Conditions, controlplanev1.AvailableCondition, controlplanev1.EtcdClusterHealthyCondition), nil
	})
	l.t.Logf("rotated the OS CA in %s", since(start))
}
