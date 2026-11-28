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
	"encoding/json"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kerrors "k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/annotations"
	"sigs.k8s.io/cluster-api/util/conditions"
	logutil "sigs.k8s.io/cluster-api/util/log"
	"sigs.k8s.io/cluster-api/util/patch"

	"github.com/trevex/chalkos/pkg/clustersecrets"

	controlplanev1 "github.com/trevex/cluster-api-provider-chalkos/controlplane/api/v1alpha1"
	"github.com/trevex/cluster-api-provider-chalkos/internal/machineutil"
)

// remediationData is what RemediationInProgressAnnotation, and then the replacement's
// RemediationForAnnotation, hold, as Cluster API's own control plane writes it: the remediated
// Machine, when its remediation started, and how many retries its sequence counts.
type remediationData struct {
	Machine    string      `json:"machine"`
	Timestamp  metav1.Time `json:"timestamp"`
	RetryCount int         `json:"retryCount"`
}

// remediationDataOf decodes an annotation's value.
func remediationDataOf(value string) (remediationData, error) {
	var d remediationData
	if err := json.Unmarshal([]byte(value), &d); err != nil {
		return remediationData{}, fmt.Errorf("decode the remediation %q: %w", value, err)
	}
	return d, nil
}

// String is the remediation as an annotation's value.
func (d remediationData) String() string {
	data, _ := json.Marshal(d) // A struct of a string, a time and an int always encodes.
	return string(data)
}

// toRemediate are the control plane's Machines, those being deleted included, that a
// MachineHealthCheck marked unhealthy and left to the control plane: HealthCheckSucceeded and
// OwnerRemediated are False.
func toRemediate(s *scope) []*clusterv1.Machine {
	var out []*clusterv1.Machine
	for _, ms := range [][]clusterv1.Machine{s.machines, s.deleting} {
		for i := range ms {
			if conditions.IsFalse(&ms[i], clusterv1.MachineHealthCheckSucceededCondition) && conditions.IsFalse(&ms[i], clusterv1.MachineOwnerRemediatedCondition) {
				out = append(out, &ms[i])
			}
		}
	}
	return out
}

// pickForRemediation is the Machine among candidates to remediate first, as Cluster API's own
// control plane picks the most broken: one a user marked with cluster.x-k8s.io/remediate-machine,
// then one without a nodeRef, whose provisioning failed, then one whose EtcdMemberHealthy,
// EtcdPodHealthy, APIServerPodHealthy, ControllerManagerPodHealthy or SchedulerPodHealthy is not
// True, compared in that order; among equals the oldest, then by name.
func pickForRemediation(candidates []*clusterv1.Machine) *clusterv1.Machine {
	order := []string{
		controlplanev1.MachineEtcdMemberHealthyCondition, controlplanev1.MachineEtcdPodHealthyCondition,
		controlplanev1.MachineAPIServerPodHealthyCondition, controlplanev1.MachineControllerManagerPodHealthyCondition,
		controlplanev1.MachineSchedulerPodHealthyCondition,
	}
	rank := func(m *clusterv1.Machine) []bool {
		r := []bool{annotations.HasRemediateMachine(m), !m.Status.NodeRef.IsDefined()}
		for _, typ := range order {
			r = append(r, !conditions.IsTrue(m, typ))
		}
		return r
	}
	return slices.MinFunc(candidates, func(a, b *clusterv1.Machine) int {
		ra, rb := rank(a), rank(b)
		for i := range ra {
			if ra[i] != rb[i] {
				if ra[i] {
					return -1
				}
				return 1
			}
		}
		if c := a.CreationTimestamp.Compare(b.CreationTimestamp.Time); c != 0 {
			return c
		}
		return cmp.Compare(a.Name, b.Name)
	})
}

// reconcileRemediation remediates one of the Machines a MachineHealthCheck left to the control
// plane, as Cluster API's own control plane does: it drops OwnerRemediated from Machines healthy
// again and a stale record of a remediation in progress, picks the Machine with
// pickForRemediation, and deletes it once remediationGate lets it, recording the remediation in
// RemediationInProgressAnnotation first. The pre-terminate hook takes the Machine out of etcd and
// revokes it; scaleUp creates its replacement. While a gate holds, the Machine's OwnerRemediated
// says why. A picked Machine that is being deleted, or a pass that took a step already, waits
// without a word: the deletion, or the step, reconciles again.
func (r *ChalkosControlPlaneReconciler) reconcileRemediation(ctx context.Context, s *scope, sec clustersecrets.Secrets) (ctrl.Result, error) {
	if err := r.clearRemediated(ctx, s); err != nil {
		return ctrl.Result{}, err
	}
	r.clearStaleRemediation(ctx, s)
	candidates := toRemediate(s)
	if len(candidates) == 0 {
		return ctrl.Result{}, nil
	}
	m := pickForRemediation(candidates)
	if !m.DeletionTimestamp.IsZero() || s.stepped {
		return ctrl.Result{}, nil
	}
	log := ctrl.LoggerFrom(ctx).WithValues("machine", m.Name)
	data, reason, message, res, err := r.remediationGate(ctx, s, sec, m)
	if err != nil {
		return ctrl.Result{}, err
	}
	if reason != "" {
		log.V(1).Info("Not remediating the Machine", "reason", reason, "message", message)
		return res, r.setOwnerRemediated(ctx, m, reason, message)
	}
	// The record is written before the Machine goes, so that a crash in between keeps it; a
	// deletion that fails leaves it stale, which a later reconcile clears.
	metav1.SetMetaDataAnnotation(&s.cp.ObjectMeta, controlplanev1.RemediationInProgressAnnotation, data.String())
	if err := s.checkpoint(ctx); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.deleteMachine(ctx, m); err != nil {
		return ctrl.Result{}, kerrors.NewAggregate([]error{err,
			r.setOwnerRemediated(ctx, m, controlplanev1.MachineRemediationInternalErrorReason, "Please check controller logs for errors")})
	}
	log.Info("Remediating: deleting an unhealthy Machine", "retryCount", data.RetryCount, "initialized", s.initialized())
	machineutil.Event(r.Recorder, s.cp, m, corev1.EventTypeNormal, "Remediating", "DeleteMachine",
		"Deleting the unhealthy Machine %s; its replacement is created once it left etcd", m.Name)
	if err := r.setOwnerRemediated(ctx, m, controlplanev1.MachineRemediationMachineDeletingReason, "Machine is deleting"); err != nil {
		return ctrl.Result{}, err
	}
	s.removing = fmt.Sprintf("the unhealthy Machine %s is deleted to be replaced", m.Name)
	s.markDeleting(m.Name, r.clock().Now())
	s.stepped = true
	// The Machine's deletion reconciles again.
	return ctrl.Result{}, nil
}

// markDeleting moves the control plane's Machine of the name from s.machines to s.deleting, as the
// next listing finds it once it was deleted at now, so that the later steps of this reconcile do
// not work on it.
func (s *scope) markDeleting(name string, now time.Time) {
	i := slices.IndexFunc(s.machines, func(m clusterv1.Machine) bool { return m.Name == name })
	if i < 0 {
		return
	}
	m := s.machines[i]
	m.DeletionTimestamp = &metav1.Time{Time: now}
	s.machines = slices.Delete(s.machines, i, i+1)
	s.deleting = append(s.deleting, m)
}

// remediationGate says why the Machine m is not remediated now, as the reason and message of its
// OwnerRemediated condition, and when to look again; an empty reason lets it go, with the
// remediation to record. The gates, in order: another remediation in progress or a Machine being
// deleted, so that one Machine is remediated at a time; the retry limits of spec.remediation,
// which retryLimits checks; a guard, or the image's check of the replacement's documents, that
// keeps any new Machine from being made, since a Machine whose replacement cannot be made is never
// deleted; and, once the control plane is initialized, a single Machine, whose replacement would
// have no etcd to join, stepProblem with m leaving, which waits for a Machine's join or deletion
// or for etcd's members unless the removal loses etcd's quorum, no other Machine with healthy
// control-plane components, and a removal that loses etcd's quorum, the last two
// CannotBeRemediated. They follow Cluster API's own control plane with three differences: etcd's
// members are read live through the other Machines rather than from the last health check, a
// learner defers the remediation through stepProblem rather than counting as an unhealthy member,
// and losesQuorum also refuses while the voters as they are have no healthy quorum. None of the
// last applies to the only Machine of a control plane that is not initialized: a first Machine
// that never bootstrapped holds no data. A control plane of more Machines passes them although it
// is not initialized, since its Machines may hold etcd's data.
func (r *ChalkosControlPlaneReconciler) remediationGate(ctx context.Context, s *scope, sec clustersecrets.Secrets, m *clusterv1.Machine) (data remediationData, reason, message string, res ctrl.Result, err error) {
	const deferred, cannot = controlplanev1.MachineRemediationDeferredReason, controlplanev1.MachineCannotBeRemediatedReason
	if v, ok := s.cp.Annotations[controlplanev1.RemediationInProgressAnnotation]; ok {
		message = "Waiting for the replacement of the Machine remediated last to be created"
		if d, err := remediationDataOf(v); err == nil {
			message = fmt.Sprintf("Waiting for the replacement of the remediated Machine %s to be created", d.Machine)
		}
		// The replacement's creation reconciles again.
		return data, deferred, message, ctrl.Result{}, nil
	}
	if len(s.deleting) > 0 {
		// The Machine's deletion reconciles again.
		return data, deferred, fmt.Sprintf("Waiting for the Machine %s, being deleted, to go", s.deleting[0].Name), ctrl.Result{}, nil
	}
	var wait time.Duration
	if data, reason, message, wait = r.retryLimits(ctx, s, m); reason != "" {
		return data, reason, message, ctrl.Result{RequeueAfter: wait}, nil
	}
	if s.held == "" {
		res = r.checkReplacement(ctx, s, m)
	}
	if s.held != "" {
		// The hold stays in s.held, so that the later steps make no Machine either.
		return data, deferred, "No Machine is remediated while no replacement can be created: " + s.held, res, nil
	}
	if !s.initialized() && len(s.machines) < 2 {
		return data, "", "", ctrl.Result{}, nil
	}
	if len(s.machines) < 2 {
		return data, cannot, "A control plane of one Machine is never remediated: its replacement would have no etcd to join; scale the control plane to three replicas", ctrl.Result{}, nil
	}
	why, err := r.stepProblem(ctx, s, sec, m)
	if err != nil {
		return data, "", "", ctrl.Result{}, err
	}
	quorumLost := why != "" && r.losesQuorum(ctx, s, sec, m)
	if why != "" && !quorumLost {
		return data, deferred, "Waiting to remediate the Machine: " + why, ctrl.Result{RequeueAfter: machineutil.RetryAfter}, nil
	}
	if !otherComponentsHealthy(s, m) {
		return data, cannot, "Removing the Machine would leave no control plane whose kube-apiserver, kube-controller-manager, kube-scheduler and etcd pods are healthy", ctrl.Result{RequeueAfter: machineutil.RetryAfter}, nil
	}
	if quorumLost {
		return data, cannot, "Removing the Machine would leave etcd without a healthy quorum: " + why, ctrl.Result{RequeueAfter: machineutil.RetryAfter}, nil
	}
	return data, "", "", ctrl.Result{}, nil
}

// retryLimits decides, as Cluster API's own control plane does, whether remediating the Machine m
// starts a new sequence of retries or retries the last one, and returns the remediation to
// record. A Machine without RemediationForAnnotation, or not up to date, starts a sequence; so
// does one that turned unhealthy minHealthyPeriodSeconds or more after the remediation it records.
// Otherwise it is a retry: within retryPeriodSeconds of that remediation it is deferred until the
// period ends, which wait says; at maxRetry retries it cannot be remediated; else the count rises.
// A record that cannot be read starts a sequence.
func (r *ChalkosControlPlaneReconciler) retryLimits(ctx context.Context, s *scope, m *clusterv1.Machine) (data remediationData, reason, message string, wait time.Duration) {
	now := r.clock().Now().UTC().Truncate(time.Second)
	data = remediationData{Machine: m.Name, Timestamp: metav1.NewTime(now)}
	v, ok := m.Annotations[controlplanev1.RemediationForAnnotation]
	if !ok || s.outOfDate(m) != "" {
		return data, "", "", 0
	}
	last, err := remediationDataOf(v)
	if err != nil {
		ctrl.LoggerFrom(ctx).Info("Starting a new sequence of remediations: the Machine's record cannot be read", "machine", m.Name, "error", err.Error())
		return data, "", "", 0
	}
	spec := s.cp.Spec.Remediation
	minHealthy := time.Duration(ptr.Deref(spec.MinHealthyPeriodSeconds, controlplanev1.DefaultMinHealthyPeriodSeconds)) * time.Second
	retryPeriod := time.Duration(ptr.Deref(spec.RetryPeriodSeconds, 0)) * time.Second
	// Without a time, both periods have passed.
	lastTime := now.Add(-2 * max(minHealthy, retryPeriod))
	if !last.Timestamp.IsZero() {
		lastTime = last.Timestamp.Time
	}
	unhealthySince := now
	if c := conditions.Get(m, clusterv1.MachineHealthCheckSucceededCondition); c != nil && c.Status == metav1.ConditionFalse && !c.LastTransitionTime.IsZero() {
		unhealthySince = c.LastTransitionTime.Time
	}
	if !unhealthySince.Before(lastTime.Add(minHealthy)) {
		return data, "", "", 0
	}
	data.RetryCount = last.RetryCount
	if end := lastTime.Add(retryPeriod); end.After(now) {
		return data, controlplanev1.MachineRemediationDeferredReason,
			fmt.Sprintf("The Machine is not remediated yet: the remediation of %s, which it replaced, was less than %s ago (retryPeriodSeconds)", last.Machine, retryPeriod),
			end.Sub(now)
	}
	if spec.MaxRetry != nil && data.RetryCount >= int(*spec.MaxRetry) {
		return data, controlplanev1.MachineCannotBeRemediatedReason,
			fmt.Sprintf("The Machine is not remediated: its remediation was retried %d times, as many as maxRetry allows", data.RetryCount), 0
	}
	data.RetryCount++
	return data, "", "", 0
}

// otherComponentsHealthy tells whether a control-plane Machine other than m, not being deleted,
// has healthy kube-apiserver, kube-controller-manager, kube-scheduler and etcd pods, as Cluster
// API's own control plane requires before it removes a Machine: a set of control-plane components
// must stay to serve the cluster and the replacement's join.
func otherComponentsHealthy(s *scope, m *clusterv1.Machine) bool {
	return slices.ContainsFunc(s.machines, func(o clusterv1.Machine) bool {
		return o.Name != m.Name && !slices.ContainsFunc(podConditionNames, func(typ string) bool { return !conditions.IsTrue(&o, typ) })
	})
}

// losesQuorum tells whether removing the Machine m's etcd member leaves etcd's voters, as
// listMembers reads them live through the other Machines, with fewer healthy members than their
// quorum, or cannot commit since the voters as they are have no healthy quorum. Cluster API's own
// control plane checks only the quorum after the removal, with the members its last health check
// read. Learners are no voters here: stepProblem defers a remediation while etcd has one. Members
// that cannot be listed tell nothing.
func (r *ChalkosControlPlaneReconciler) losesQuorum(ctx context.Context, s *scope, sec clustersecrets.Secrets, m *clusterv1.Machine) bool {
	members, why := r.listMembers(ctx, s, sec, m.Name)
	if why != "" {
		return false
	}
	own := memberOf(members, m)
	voters, healthy, left, leftHealthy := 0, 0, 0, 0
	for _, mem := range members {
		if mem.GetLearner() {
			continue
		}
		ok := mem.GetUnhealthy() == ""
		voters++
		if ok {
			healthy++
		}
		if mem == own {
			continue
		}
		left++
		if ok {
			leftHealthy++
		}
	}
	return healthy < quorum(voters) || leftHealthy < quorum(left)
}

// setOwnerRemediated sets the Machine's OwnerRemediated condition False with the reason and
// message, and writes it when it changed, owning only that condition, so that a
// MachineHealthCheck's HealthCheckSucceeded written meanwhile stays. A Machine that is gone is
// left alone.
func (r *ChalkosControlPlaneReconciler) setOwnerRemediated(ctx context.Context, m *clusterv1.Machine, reason, message string) error {
	message = machineutil.Truncate(message)
	if c := conditions.Get(m, clusterv1.MachineOwnerRemediatedCondition); c != nil && c.Status == metav1.ConditionFalse && c.Reason == reason && c.Message == message {
		return nil
	}
	h, err := patch.NewHelper(m, r.Client)
	if err != nil {
		return err
	}
	conditions.Set(m, metav1.Condition{Type: clusterv1.MachineOwnerRemediatedCondition, Status: metav1.ConditionFalse, Reason: reason, Message: message})
	if err := h.Patch(ctx, m, patch.WithOwnedConditions{Conditions: []string{clusterv1.MachineOwnerRemediatedCondition}}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("update the OwnerRemediated condition of the Machine %s: %w", m.Name, err)
	}
	return nil
}

// clearRemediated drops the OwnerRemediated condition of the Machines not being deleted that are
// healthy again, HealthCheckSucceeded True, as Cluster API's own control plane does, so that a
// later remediation starts from a MachineHealthCheck's new verdict.
func (r *ChalkosControlPlaneReconciler) clearRemediated(ctx context.Context, s *scope) error {
	for i := range s.machines {
		m := &s.machines[i]
		if !conditions.IsTrue(m, clusterv1.MachineHealthCheckSucceededCondition) || !conditions.IsFalse(m, clusterv1.MachineOwnerRemediatedCondition) {
			continue
		}
		h, err := patch.NewHelper(m, r.Client)
		if err != nil {
			return err
		}
		conditions.Delete(m, clusterv1.MachineOwnerRemediatedCondition)
		if err := h.Patch(ctx, m, patch.WithOwnedConditions{Conditions: []string{clusterv1.MachineOwnerRemediatedCondition}}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("drop the OwnerRemediated condition of the Machine %s: %w", m.Name, err)
		}
		ctrl.LoggerFrom(ctx).Info("A Machine is healthy again; dropped its OwnerRemediated condition", "machine", m.Name)
	}
	return nil
}

// clearStaleRemediation drops RemediationInProgressAnnotation once no replacement is due: the
// control plane has as many Machines not being deleted as spec.replicas asks for, or one was
// created after the remediation started, its replacement, whose creation did not drop the record,
// as after a crash. A record that cannot be read is dropped too, with a Warning event. The
// ChalkosControlPlane's patch at the end of the reconcile writes the change.
func (r *ChalkosControlPlaneReconciler) clearStaleRemediation(ctx context.Context, s *scope) {
	v, ok := s.cp.Annotations[controlplanev1.RemediationInProgressAnnotation]
	if !ok {
		return
	}
	stale := len(s.machines) >= int(ptr.Deref(s.cp.Spec.Replicas, 1))
	if d, err := remediationDataOf(v); err != nil {
		stale = true
		machineutil.Event(r.Recorder, s.cp, nil, corev1.EventTypeWarning, "RemediationRecordDropped", "ClearRemediation",
			"Dropped the record of a remediation in progress that cannot be read: %s", machineutil.Truncate(err.Error()))
	} else if slices.ContainsFunc(s.machines, func(m clusterv1.Machine) bool { return m.CreationTimestamp.After(d.Timestamp.Time) }) {
		stale = true
	}
	if stale {
		delete(s.cp.Annotations, controlplanev1.RemediationInProgressAnnotation)
		ctrl.LoggerFrom(ctx).Info("Dropped the record of a remediation that needs no replacement any more", "record", v)
	}
}

// setRemediating sets the Remediating condition, as Cluster API's own control plane does: true
// while a Machine a MachineHealthCheck marked unhealthy is left to the control plane, with those
// Machines' OwnerRemediated conditions aggregated, and false otherwise, naming the unhealthy
// Machines the control plane does not remediate.
func setRemediating(s *scope) {
	marked := toRemediate(s)
	if len(marked) == 0 {
		var others []string
		for _, ms := range [][]clusterv1.Machine{s.machines, s.deleting} {
			for i := range ms {
				if conditions.IsFalse(&ms[i], clusterv1.MachineHealthCheckSucceededCondition) {
					others = append(others, ms[i].Name)
				}
			}
		}
		message := ""
		if len(others) > 0 {
			slices.Sort(others)
			noun, verb := "Machine", "is"
			if len(others) > 1 {
				noun, verb = "Machines", "are"
			}
			message = fmt.Sprintf("%s %s %s not healthy (not to be remediated by the ChalkosControlPlane)", noun,
				logutil.ListToString(others, func(n string) string { return n }, 3), verb)
		}
		conditions.Set(s.cp, metav1.Condition{Type: controlplanev1.RemediatingCondition, Status: metav1.ConditionFalse, Reason: controlplanev1.NotRemediatingReason, Message: message})
		return
	}
	c, err := conditions.NewAggregateCondition(marked, clusterv1.MachineOwnerRemediatedCondition, conditions.TargetConditionType(controlplanev1.RemediatingCondition))
	if err != nil {
		conditions.Set(s.cp, metav1.Condition{Type: controlplanev1.RemediatingCondition, Status: metav1.ConditionUnknown,
			Reason: controlplanev1.RemediatingInternalErrorReason, Message: "Please check controller logs for errors"})
		return
	}
	conditions.Set(s.cp, metav1.Condition{Type: controlplanev1.RemediatingCondition, Status: metav1.ConditionTrue,
		Reason: controlplanev1.RemediatingReason, Message: machineutil.Truncate(c.Message)})
}

// setLastRemediation records in status.lastRemediation the remediation in progress, or else the
// latest one a Machine's RemediationForAnnotation records, as Cluster API's own control plane
// does. Records that cannot be read are skipped.
func setLastRemediation(s *scope) {
	var last *remediationData
	if v, ok := s.cp.Annotations[controlplanev1.RemediationInProgressAnnotation]; ok {
		if d, err := remediationDataOf(v); err == nil {
			last = &d
		}
	}
	if last == nil {
		for _, ms := range [][]clusterv1.Machine{s.machines, s.deleting} {
			for i := range ms {
				v, ok := ms[i].Annotations[controlplanev1.RemediationForAnnotation]
				if !ok {
					continue
				}
				if d, err := remediationDataOf(v); err == nil && (last == nil || last.Timestamp.Before(&d.Timestamp)) {
					last = &d
				}
			}
		}
	}
	if last != nil {
		s.cp.Status.LastRemediation = controlplanev1.LastRemediationStatus{
			Machine: last.Machine, Time: last.Timestamp, RetryCount: ptr.To(int32(last.RetryCount)),
		}
	}
}
