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
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/conditions"
	logutil "sigs.k8s.io/cluster-api/util/log"
	"sigs.k8s.io/cluster-api/util/patch"

	kubernetesv1 "github.com/trevex/chalkos/pkg/api/kubernetes/v1"
	"github.com/trevex/chalkos/pkg/clustersecrets"
	sdkkubernetes "github.com/trevex/chalkos/pkg/sdk/layers/kubernetes"

	controlplanev1 "github.com/trevex/cluster-api-provider-chalkos/controlplane/api/v1alpha1"
	"github.com/trevex/cluster-api-provider-chalkos/internal/machineutil"
	"github.com/trevex/cluster-api-provider-chalkos/pkg/node"
)

// healthInterval is how often an initialized control plane reads its Machines' health when
// nothing else reconciles it, so that a MachineHealthCheck watching their health conditions sees
// a change within it.
const healthInterval = time.Minute

// healthTimeout bounds one read of a node's status, and one listing of etcd's members through a
// node, so that a node that does not answer delays a pass by as much at most and reads as
// unreachable.
const healthTimeout = 15 * time.Second

// The messages of the health conditions while they cannot be read yet, as Cluster API's own
// control plane gives them.
const (
	waitingForInitialization = "Waiting for Cluster control plane to be initialized"
	waitingForEndpoint       = "Waiting for Cluster spec.controlPlaneEndpoint to be set"
)

// podConditionType pairs a control-plane component, as chalkd names its static pod, with the
// Machine condition that reports it.
type podConditionType struct{ component, condition string }

// podConditionTypes are the static pods a control-plane Machine's conditions report, in order.
var podConditionTypes = []podConditionType{
	{sdkkubernetes.APIServer, controlplanev1.MachineAPIServerPodHealthyCondition},
	{sdkkubernetes.ControllerManager, controlplanev1.MachineControllerManagerPodHealthyCondition},
	{sdkkubernetes.Scheduler, controlplanev1.MachineSchedulerPodHealthyCondition},
	{sdkkubernetes.Etcd, controlplanev1.MachineEtcdPodHealthyCondition},
}

// podConditionNames are the conditions of podConditionTypes, in order.
var podConditionNames = func() []string {
	names := make([]string, 0, len(podConditionTypes))
	for _, p := range podConditionTypes {
		names = append(names, p.condition)
	}
	return names
}()

// healthConditions are the conditions of a control-plane Machine that reconcileHealth sets:
// EtcdMemberHealthy, then the pods'.
var healthConditions = append([]string{controlplanev1.MachineEtcdMemberHealthyCondition}, podConditionNames...)

// reconcileHealth sets each control-plane Machine's health conditions from its node's status and
// etcd's members, as the first control plane that answers lists them, writes the Machines whose
// conditions changed, and sets the ChalkosControlPlane's EtcdClusterHealthy and
// ControlPlaneComponentsHealthy. Before the control plane is initialized every one of them waits
// for it, and no node is asked, as with Cluster API's own control plane. It returns when to read
// the health again: after healthInterval once the control plane is initialized.
func (r *ChalkosControlPlaneReconciler) reconcileHealth(ctx context.Context, s *scope, sec clustersecrets.Secrets) (ctrl.Result, error) {
	if !s.initialized() {
		for _, ms := range [][]clusterv1.Machine{s.machines, s.deleting} {
			for i := range ms {
				if err := r.setMachineConditions(ctx, &ms[i], waitingHealth()); err != nil {
					return ctrl.Result{}, err
				}
			}
		}
		setAggregatesUnknown(s, waitingForInitialization)
		return ctrl.Result{}, nil
	}
	members, why, installed, err := r.readHealth(ctx, s, sec)
	if err != nil {
		return ctrl.Result{}, err
	}
	for i := range s.machines {
		m := &s.machines[i]
		ns := s.statuses[m.Name]
		if err := r.setMachineConditions(ctx, m, machineHealth(m, installed[m.Name], ns.status, ns.err, members, why)); err != nil {
			return ctrl.Result{}, err
		}
	}
	for i := range s.deleting {
		if err := r.setMachineConditions(ctx, &s.deleting[i], machineHealth(&s.deleting[i], false, nil, nil, nil, "")); err != nil {
			return ctrl.Result{}, err
		}
	}
	conditions.Set(s.cp, etcdClusterCondition(s, members, why))
	conditions.Set(s.cp, aggregateMachineConditions(s, podConditionNames, nil, controlplanev1.ControlPlaneComponentsHealthyCondition,
		controlplanev1.ControlPlaneComponentsHealthyReason, controlplanev1.ControlPlaneComponentsNotHealthyReason,
		controlplanev1.ControlPlaneComponentsHealthUnknownReason, "control plane"))
	return ctrl.Result{RequeueAfter: healthInterval}, nil
}

// waitingHealth is a Machine's health conditions, in the order of healthConditions, while the
// control plane is not initialized.
func waitingHealth() []metav1.Condition {
	conds := make([]metav1.Condition, 0, len(healthConditions))
	for _, typ := range healthConditions {
		reason := controlplanev1.MachinePodInspectionFailedReason
		if typ == controlplanev1.MachineEtcdMemberHealthyCondition {
			reason = controlplanev1.MachineEtcdMemberInspectionFailedReason
		}
		conds = append(conds, metav1.Condition{Type: typ, Status: metav1.ConditionUnknown, Reason: reason, Message: waitingForInitialization})
	}
	return conds
}

// setAggregatesUnknown sets the ChalkosControlPlane's EtcdClusterHealthy and
// ControlPlaneComponentsHealthy to Unknown with the message, while they cannot be read.
func setAggregatesUnknown(s *scope, message string) {
	conditions.Set(s.cp, metav1.Condition{Type: controlplanev1.EtcdClusterHealthyCondition, Status: metav1.ConditionUnknown,
		Reason: controlplanev1.EtcdClusterInspectionFailedReason, Message: message})
	conditions.Set(s.cp, metav1.Condition{Type: controlplanev1.ControlPlaneComponentsHealthyCondition, Status: metav1.ConditionUnknown,
		Reason: controlplanev1.ControlPlaneComponentsInspectionFailedReason, Message: message})
}

// readHealth reads what the health conditions of the control plane's Machines that are not being
// deleted come from, in parallel: etcd's members, as listMembers reads them, whether each Machine
// is installed, and the status of each installed Machine's node, which it adds to s.statuses. Each
// read of a node is bounded by r.readTimeout, so that a node that does not answer delays the pass
// by as much at most and reads as unreachable.
func (r *ChalkosControlPlaneReconciler) readHealth(ctx context.Context, s *scope, sec clustersecrets.Secrets) (
	members []*kubernetesv1.EtcdMember, why string, installed map[string]bool, err error) {
	ok := make([]bool, len(s.machines))
	read := make([]*nodeStatus, len(s.machines))
	var g errgroup.Group
	// listMembers alone writes s.memberLists, and each Machine's read writes only its own
	// elements of ok and read; s.statuses is written once every read is done.
	g.Go(func() error {
		members, why = r.listMembers(ctx, s, sec, "")
		return nil
	})
	for i := range s.machines {
		m := &s.machines[i]
		_, cached := s.statuses[m.Name]
		g.Go(func() error {
			var err error
			if ok[i], err = r.installed(ctx, m); err != nil || !ok[i] || cached {
				return err
			}
			st, err := r.readStatus(ctx, m, sec)
			read[i] = &nodeStatus{status: st, err: err}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, "", nil, err
	}
	installed = make(map[string]bool, len(s.machines))
	for i, m := range s.machines {
		installed[m.Name] = ok[i]
		if read[i] != nil {
			if s.statuses == nil {
				s.statuses = map[string]nodeStatus{}
			}
			s.statuses[m.Name] = *read[i]
		}
	}
	return members, why, installed, nil
}

// machineHealth is the Machine m's health conditions, in the order of healthConditions, from
// whether it is installed, its node's status st or the error err that reading it failed with,
// and etcd's members. A Machine being deleted reports its deletion.
func machineHealth(m *clusterv1.Machine, installed bool, st *kubernetesv1.StatusResponse, err error, members []*kubernetesv1.EtcdMember, why string) []metav1.Condition {
	if !m.DeletionTimestamp.IsZero() {
		conds := make([]metav1.Condition, 0, len(healthConditions))
		for _, typ := range healthConditions {
			reason := controlplanev1.MachinePodDeletingReason
			if typ == controlplanev1.MachineEtcdMemberHealthyCondition {
				reason = controlplanev1.MachineEtcdMemberDeletingReason
			}
			conds = append(conds, metav1.Condition{Type: typ, Status: metav1.ConditionFalse, Reason: reason, Message: "Machine is deleting"})
		}
		return conds
	}
	return append([]metav1.Condition{etcdMemberCondition(m, installed, members, why)}, podConditions(installed, st, err)...)
}

// memberOf is the etcd member of the Machine m among members, by its name or, for a member that
// has none yet, at one of its peer URLs; nil when it has none.
func memberOf(members []*kubernetesv1.EtcdMember, m *clusterv1.Machine) *kubernetesv1.EtcdMember {
	urls := etcdPeerURLs(m)
	for _, mem := range members {
		if mem.GetName() == m.Name || (mem.GetName() == "" && slices.ContainsFunc(mem.GetPeerUrls(), func(u string) bool { return slices.Contains(urls, u) })) {
			return mem
		}
	}
	return nil
}

// etcdMemberCondition is the Machine m's EtcdMemberHealthy condition from etcd's members, with
// the messages of Cluster API's own control plane where it has them; why says, when no control
// plane listed the members, what they answered, and is the message then.
//
// A Machine that is not installed stands for one without a Node, a member's name for the Node's
// name, which chalkd gives the Machine's, and the member's unhealthy for an etcd alarm: chalkd
// lists no alarms, but tells a member that does not answer its health check.
func etcdMemberCondition(m *clusterv1.Machine, installed bool, members []*kubernetesv1.EtcdMember, why string) metav1.Condition {
	c := metav1.Condition{Type: controlplanev1.MachineEtcdMemberHealthyCondition, Status: metav1.ConditionFalse, Reason: controlplanev1.MachineEtcdMemberNotHealthyReason}
	switch mem := memberOf(members, m); {
	case !installed:
		c.Status, c.Reason, c.Message = metav1.ConditionUnknown, controlplanev1.MachineEtcdMemberInspectionFailedReason, "Waiting for the Machine to be installed"
	case why != "":
		c.Status, c.Reason, c.Message = metav1.ConditionUnknown, controlplanev1.MachineEtcdMemberInspectionFailedReason, strings.ToUpper(why[:1])+why[1:]
	case mem == nil:
		c.Message = fmt.Sprintf("Etcd doesn't have an etcd member for Node %s", m.Name)
	case mem.GetLearner():
		c.Message = "Waiting for learner etcd member to be promoted"
	case mem.GetUnhealthy() != "":
		// Without etcd's error, whose text varies from one health check to the next.
		c.Message = "The Machine's etcd member does not answer"
	default:
		c.Status, c.Reason = metav1.ConditionTrue, controlplanev1.MachineEtcdMemberHealthyReason
	}
	return c
}

// podConditions are a Machine's pod conditions, in the order of podConditionTypes, from its node's
// status st, or the error err that reading it failed with; st and err are not read for a Machine
// that is not installed.
//
// The node's status stands for the Node and its mirror pods: a node that does not answer for it
// for an unreachable Node, a node that has not bootstrapped or joined the cluster for a Node whose
// pods are still provisioning, and its Node's Ready condition, as chalkd reads it, for the Node's.
// chalkd reports each static pod with the image of its mirror pod, empty while it has none, and
// with a message when it does not run the image the node's config names or is not Ready. A Ready
// pod is running, whatever image it runs, as Cluster API's own control plane reports a Ready pod;
// a pod the status does not report, as from an older chalkd or a node that could not read its
// pods, could not be inspected.
func podConditions(installed bool, st *kubernetesv1.StatusResponse, err error) []metav1.Condition {
	conds := make([]metav1.Condition, 0, len(podConditionTypes))
	for _, p := range podConditionTypes {
		c := metav1.Condition{Type: p.condition, Status: metav1.ConditionUnknown, Reason: controlplanev1.MachinePodInspectionFailedReason}
		switch pod := sdkkubernetes.StaticPod(st, p.component); {
		case !installed:
			c.Message = "Waiting for the Machine to be installed"
		case err != nil:
			c.Message = "The Machine's node does not answer for its status: " + node.ConditionError(err)
		case st.GetPhase() != kubernetesv1.Phase_PHASE_BOOTSTRAPPED:
			c.Status, c.Reason, c.Message = metav1.ConditionFalse, controlplanev1.MachinePodProvisioningReason, phaseMessage(st.GetPhase())
		case st.GetNodeReady() == string(corev1.ConditionUnknown):
			c.Message = "Node Ready condition is Unknown, Pod data might be stale"
		case len(st.GetControlPlaneStaticPods()) == 0:
			c.Message = "The Machine's node reports no static pods"
		case pod == nil:
			c.Message = "The Machine's node does not report " + p.component
		case pod.GetImage() == "":
			c.Status, c.Reason, c.Message = metav1.ConditionFalse, controlplanev1.MachinePodDoesNotExistReason, cmp.Or(pod.GetMessage(), "Pod does not exist")
		case !pod.GetReady():
			c.Status, c.Reason, c.Message = metav1.ConditionFalse, controlplanev1.MachinePodProvisioningReason, cmp.Or(pod.GetMessage(), "Waiting for startup or readiness probes")
		default:
			c.Status, c.Reason = metav1.ConditionTrue, controlplanev1.MachinePodRunningReason
		}
		conds = append(conds, c)
	}
	return conds
}

// phaseMessage is the message of the pod conditions of a Machine whose node is in the phase,
// which is not PHASE_BOOTSTRAPPED.
func phaseMessage(phase kubernetesv1.Phase) string {
	switch phase {
	case kubernetesv1.Phase_PHASE_PREPARING, kubernetesv1.Phase_PHASE_WAITING, kubernetesv1.Phase_PHASE_JOINING:
		return "Waiting for the Machine to join the cluster"
	case kubernetesv1.Phase_PHASE_ETCD_DATA_MISSING:
		return "The Machine's node lost its etcd data; its control plane does not start until etcd is restored or the node is reinstalled"
	case kubernetesv1.Phase_PHASE_LEFT:
		return "The Machine's node left etcd; it joins the cluster again only once reinstalled"
	case kubernetesv1.Phase_PHASE_PREPARATION_FAILED:
		return "The preparation of the Machine's node's Kubernetes files failed"
	case kubernetesv1.Phase_PHASE_NO_CLUSTER:
		return "The Machine's node's config gives no Kubernetes cluster for its image"
	}
	return fmt.Sprintf("The Machine's node is in phase %s", strings.TrimPrefix(phase.String(), "PHASE_"))
}

// setMachineConditions sets want on the Machine m and writes them when one changed, or was set
// for an older generation of the Machine. A Machine that is gone is left alone.
func (r *ChalkosControlPlaneReconciler) setMachineConditions(ctx context.Context, m *clusterv1.Machine, want []metav1.Condition) error {
	changed := false
	for i := range want {
		want[i].Message = machineutil.Truncate(want[i].Message)
		got := conditions.Get(m, want[i].Type)
		changed = changed || got == nil || got.Status != want[i].Status || got.Reason != want[i].Reason || got.Message != want[i].Message ||
			got.ObservedGeneration != m.Generation
	}
	if !changed {
		return nil
	}
	h, err := patch.NewHelper(m, r.Client)
	if err != nil {
		return err
	}
	for _, c := range want {
		conditions.Set(m, c)
	}
	if err := h.Patch(ctx, m, patch.WithOwnedConditions{Conditions: healthConditions}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("update the health conditions of the Machine %s: %w", m.Name, err)
	}
	return nil
}

// addReadinessGates adds to the Machine the gates of controlplanev1.MachineReadinessGates it
// lacks and whose conditions it carries already with a reason other than InspectionFailed,
// keeping its others, and tells whether it added any. A Machine made before the control plane set
// these conditions gets each gate once the condition is inspected, so that its Ready does not
// turn False for a condition not yet reported, as on a node whose image reports no static pods.
// A gate once added stays.
func addReadinessGates(m *clusterv1.Machine) bool {
	added := false
	for _, g := range controlplanev1.MachineReadinessGates {
		c := conditions.Get(m, g.ConditionType)
		if c != nil && c.Reason != clusterv1.InspectionFailedReason && !slices.ContainsFunc(m.Spec.ReadinessGates, func(h clusterv1.MachineReadinessGate) bool { return h.ConditionType == g.ConditionType }) {
			m.Spec.ReadinessGates = append(m.Spec.ReadinessGates, g)
			added = true
		}
	}
	return added
}

// etcdClusterCondition is the EtcdClusterHealthy condition, as Cluster API's own control plane
// computes it: the aggregate of the Machines' EtcdMemberHealthy, False also for each member whose
// name is no Machine's, a member without a name included. While no control plane lists the
// members, the Machines' conditions say so and no member is compared.
func etcdClusterCondition(s *scope, members []*kubernetesv1.EtcdMember, why string) metav1.Condition {
	var errs []string
	if why == "" {
		for _, mem := range members {
			name := mem.GetName()
			switch {
			case name == "":
				name = fmt.Sprintf("%d (Name not yet assigned)", mem.GetId())
			case s.machine(name) != nil || s.isDeleting(name):
				continue
			}
			errs = append(errs, fmt.Sprintf("Etcd member %s does not have a corresponding Machine", name))
		}
	}
	return aggregateMachineConditions(s, []string{controlplanev1.MachineEtcdMemberHealthyCondition}, errs, controlplanev1.EtcdClusterHealthyCondition,
		controlplanev1.EtcdClusterHealthyReason, controlplanev1.EtcdClusterNotHealthyReason, controlplanev1.EtcdClusterHealthUnknownReason, "etcd member")
}

// aggregateMachineConditions is the condition of the type typ that sums up the conditions of the
// types machineConditions of every control-plane Machine, those being deleted included, as Cluster
// API's own control plane aggregates them: False when a Machine's condition is False or errs names
// something no Machine reports; else Unknown when a condition is Unknown on a Machine that has a
// providerID; else True when a Machine reports one; else Unknown, as without Machines. The message
// groups the Machines by what their conditions say, most Machines first, and lists errs after them.
func aggregateMachineConditions(s *scope, machineConditions, errs []string, typ, trueReason, falseReason, unknownReason, note string) metav1.Condition {
	withErrors, withUnknown, withInfo := false, false, false
	byMessage := map[string][]string{}
	for _, ms := range [][]clusterv1.Machine{s.machines, s.deleting} {
		for i := range ms {
			m := &ms[i]
			var lines []string
			count := 0
			messages := map[string]bool{}
			for _, t := range machineConditions {
				mc := conditions.Get(m, t)
				if mc == nil {
					continue
				}
				count++
				messages[mc.Message] = true
				text := mc.Message
				if text == "" {
					text = fmt.Sprintf("condition is %s", mc.Status)
				}
				switch {
				case mc.Status == metav1.ConditionTrue:
					withInfo = true
				case mc.Status == metav1.ConditionFalse:
					withErrors = true
					lines = append(lines, fmt.Sprintf("  * %s: %s", mc.Type, text))
				case m.Spec.ProviderID == "":
					// A Machine whose infrastructure is not provisioned yet is no news.
					withInfo = true
				default:
					withUnknown = true
					lines = append(lines, fmt.Sprintf("  * %s: %s", mc.Type, text))
				}
			}
			if len(lines) == 0 {
				continue
			}
			message := strings.Join(lines, "\n")
			if count > 1 && len(messages) == 1 {
				for text := range messages {
					message = "  * Control plane components: " + text
				}
			}
			byMessage[message] = append(byMessage[message], m.Name)
		}
	}
	order := make([]string, 0, len(byMessage))
	for message, names := range byMessage {
		slices.Sort(names)
		order = append(order, message)
	}
	// The Machines' names order messages of as many Machines, so that the message is stable.
	slices.SortFunc(order, func(a, b string) int {
		if d := len(byMessage[b]) - len(byMessage[a]); d != 0 {
			return d
		}
		return strings.Compare(strings.Join(byMessage[a], ","), strings.Join(byMessage[b], ","))
	})
	parts := make([]string, 0, len(order)+len(errs))
	for _, message := range order {
		names := byMessage[message]
		noun := "Machine"
		if len(names) > 1 {
			noun = "Machines"
		}
		parts = append(parts, fmt.Sprintf("* %s %s:\n%s", noun, logutil.ListToString(names, func(n string) string { return n }, 3), message))
	}
	for _, e := range errs {
		parts = append(parts, "* "+e)
	}
	c := metav1.Condition{Type: typ, Message: machineutil.Truncate(strings.Join(parts, "\n"))}
	switch {
	case len(errs) > 0 || withErrors:
		c.Status, c.Reason = metav1.ConditionFalse, falseReason
	case withUnknown:
		c.Status, c.Reason = metav1.ConditionUnknown, unknownReason
	case withInfo:
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, trueReason, ""
	default:
		c.Status, c.Reason, c.Message = metav1.ConditionUnknown, unknownReason, fmt.Sprintf("No Machines reporting %s status", note)
	}
	return c
}
