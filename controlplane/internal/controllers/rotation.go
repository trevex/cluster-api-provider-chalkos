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
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util"
	"sigs.k8s.io/cluster-api/util/conditions"
	logutil "sigs.k8s.io/cluster-api/util/log"

	"github.com/trevex/chalkos/pkg/clustersecrets"
	"github.com/trevex/chalkos/pkg/sdk"
	"github.com/trevex/chalkos/pkg/sdk/layers"
	"github.com/trevex/chalkos/pkg/sdk/rotation"

	bootstrapv1 "github.com/trevex/cluster-api-provider-chalkos/bootstrap/api/v1alpha1"
	controlplanev1 "github.com/trevex/cluster-api-provider-chalkos/controlplane/api/v1alpha1"
	"github.com/trevex/cluster-api-provider-chalkos/internal/machineutil"
	"github.com/trevex/cluster-api-provider-chalkos/pkg/documents"
	"github.com/trevex/cluster-api-provider-chalkos/pkg/node"
	"github.com/trevex/cluster-api-provider-chalkos/pkg/secrets"
)

// requeueNow is the shortest requeue, of a rotation step that moves on or whose save conflicted
// with another write of the secrets: reconcile again at once.
const requeueNow = time.Millisecond

// rotationTimeout bounds each call of a rotation step to a node and each step a control plane
// runs for it, such as the rewrite of the encrypted objects. A step holds its reconcile for up to
// that long, which the manager's other workers absorb; a delivery a node has not confirmed within
// it is sent again.
const rotationTimeout = 5 * time.Minute

// reconcileRotation takes one step of the rotation chooseRotation picks, or policyRotation while
// no rotation runs and no entry of spec.rotations waits, on every installed Machine of the
// Cluster, and returns the secrets as stored after it, for the steps that follow.
// It does not run before the control plane is initialized, nor in a pass that took another step,
// and waits while a control-plane Machine is being deleted or the bootstrap provider reports an
// install running. An install fences the secrets Secret as it begins (secrets.FenceInstall), and
// the Step runs on the Secret at the version the Machines were listed at (Store.Pin), so a Step
// either sees the install running or fails with ErrConflict: no node installs from the secrets of
// before a phase the Step saves. It also waits for an installed Machine without an InternalIP or
// whose ChalkosConfig is gone, rather than leaving it out. A rotation the provider did not begin,
// as one chalkctl began, is reported and never stepped. It mirrors the record the secrets Secret
// holds into status.rotation and status.rotations.
func (r *ChalkosControlPlaneReconciler) reconcileRotation(ctx context.Context, s *scope, sec clustersecrets.Secrets) (ctrl.Result, clustersecrets.Secrets, error) {
	if !s.initialized() || s.stepped {
		return ctrl.Result{}, sec, nil
	}
	log := ctrl.LoggerFrom(ctx)
	store := secrets.NewStore(uncached{Client: r.Client, reader: r.APIReader}, client.ObjectKeyFromObject(s.cluster), r.clock().Now)
	// Keep is set before Settle, which may trim the outcomes too.
	store.Keep = specIDs(s.cp)
	if _, _, err := store.Load(ctx); err != nil {
		return ctrl.Result{}, sec, err
	}
	switch settled, err := store.Settle(ctx); {
	case errors.Is(err, rotation.ErrConflict):
		return ctrl.Result{RequeueAfter: requeueNow}, sec, nil
	case err != nil:
		return ctrl.Result{}, sec, err
	case settled:
		log.Info("Recorded the rotation that ended outside the provider as finished")
	}
	// installedNodes lists the Machines below at the version pinned here. An install that begins
	// meanwhile moves the Secret on (secrets.FenceInstall), so the Step fails with ErrConflict
	// rather than leave out a Machine that installs from the secrets of before it.
	store.Pin()
	loaded, err := store.Secrets()
	if err != nil {
		return ctrl.Result{}, sec, err
	}
	c, foreign := chooseRotation(s.cp, store.Record(), loaded.Rotation)
	if c == nil && loaded.Rotation == nil {
		// The policy reads the secrets as stored, in which a CA a rotation replaced is new.
		list, err := sdk.Expiries(layers.All(), loaded)
		if err != nil {
			return ctrl.Result{}, loaded, fmt.Errorf("the CAs' expiry: %w", err)
		}
		c = policyRotation(s.cp, store.Record(), list, r.clock().Now())
	}
	waiting := ""
	// stored are the secrets as the step leaves them, which the deferred mirror and the caller read.
	stored := loaded
	defer func() { mirrorRotation(s.cp, stored.Rotation, store.Record(), waiting) }()
	switch {
	case foreign:
		rot := loaded.Rotation
		s.rotating = &metav1.Condition{
			Type: controlplanev1.RotatingCondition, Status: metav1.ConditionTrue, Reason: controlplanev1.RotatingReason,
			Message: fmt.Sprintf("A rotation of the %s that the ChalkosControlPlane did not begin runs, in its %s phase; finish it with chalkctl rotate while the Cluster is paused", rot.Kind.Name(), rot.Phase),
		}
		// No watch reports that the rotation ended outside the provider; the requeue does.
		return ctrl.Result{RequeueAfter: machineutil.RetryAfter}, loaded, nil
	case c == nil:
		s.rotating = &metav1.Condition{Type: controlplanev1.RotatingCondition, Status: metav1.ConditionFalse, Reason: controlplanev1.NotRotatingReason}
		return ctrl.Result{}, loaded, nil
	}
	runs := loaded.Rotation != nil
	// held sets the Rotating condition of the chosen rotation held by what follows its name, and
	// what status.rotation waits for.
	held := func(reason, what string) {
		cond := heldCondition(c, runs, reason, what)
		s.rotating = &cond
		if runs {
			waiting = cond.Message
		}
	}

	nodes, wait, bad, err := r.installedNodes(ctx, s, false)
	switch {
	case err == nil && len(bad) > 0:
		// Every node takes part in a rotation: one whose documents cannot be built holds it.
		err = bad[0]
		log.Info("The rotation cannot step", "rotation", c.id, "error", err.Error())
		held(controlplanev1.RotatingInternalErrorReason, "cannot step: "+err.Error())
		return ctrl.Result{RequeueAfter: machineutil.RetryAfter}, loaded, nil
	case err != nil:
		return ctrl.Result{}, loaded, err
	}
	switch {
	case len(s.deleting) > 0:
		held(controlplanev1.RotationWaitingForNodesReason, fmt.Sprintf("waits for the Machine %s to be deleted", s.deleting[0].Name))
		return ctrl.Result{RequeueAfter: machineutil.RetryAfter}, loaded, nil
	case wait != "":
		held(controlplanev1.RotationWaitingForNodesReason, "waits for "+wait)
		return ctrl.Result{RequeueAfter: machineutil.RetryAfter}, loaded, nil
	}

	store.Next = secrets.Running{ID: c.id, Kind: c.kind, Source: string(c.source)}
	// Nothing after this step creates or deletes a Machine; the mark keeps it so should the steps be
	// reordered.
	s.stepped = true
	p, err := r.driver(s.cluster).Step(ctx, store, nodes, rotation.Request{Kind: c.kind, Begin: c.begin, Proceed: c.proceed})
	var serr error
	if stored, serr = store.Secrets(); serr != nil {
		return ctrl.Result{}, loaded, serr
	}
	runs = stored.Rotation != nil
	switch {
	case errors.Is(err, rotation.ErrConflict):
		log.Info("The cluster's secrets changed during the rotation's step; stepping again", "rotation", c.id, "error", err.Error())
		return ctrl.Result{RequeueAfter: requeueNow}, stored, nil
	case err != nil:
		log.Info("The rotation's step failed", "rotation", c.id, "error", err.Error())
		held(controlplanev1.RotatingReason, "failed: "+stepError(err))
		return ctrl.Result{RequeueAfter: machineutil.RetryAfter}, stored, nil
	}
	if p.Saved != rotation.TransitionNone {
		log.Info("Saved a step of the rotation", "rotation", c.id, "kind", c.kind, "transition", p.Saved)
	}
	for _, w := range p.Warnings {
		log.Info("The rotation warns", "rotation", c.id, "warning", w)
	}
	if f := p.Finished; f != nil {
		r.rotationFinished(ctx, s, c, f)
		s.rotating = &metav1.Condition{Type: controlplanev1.RotatingCondition, Status: metav1.ConditionFalse, Reason: controlplanev1.NotRotatingReason}
		// The next pass picks the next rotation.
		return ctrl.Result{RequeueAfter: requeueNow}, stored, nil
	}
	cond := rotatingCondition(c, p)
	s.rotating = &cond
	w := p.WaitingFor
	if w.Proceed != nil || w.Guard != nil || len(w.Nodes) > 0 {
		waiting = cond.Message
	}
	res := ctrl.Result{RequeueAfter: p.RequeueAfter}
	switch {
	case w.Proceed != nil:
		// A pause moves on only once proceed is raised, which the ChalkosControlPlane's watch
		// reports; the requeue converges Machines added meanwhile, and writes nothing otherwise.
		res.RequeueAfter = rotation.GuardRequeue
	case res.RequeueAfter == 0:
		res.RequeueAfter = requeueNow
	}
	return res, stored, nil
}

// documentsError is the failure to build a Machine's documents, which the Rotating condition
// reports rather than the reconcile.
type documentsError struct {
	machine string
	err     error
}

func (e *documentsError) Error() string {
	return fmt.Sprintf("the documents of the Machine %s: %v", e.machine, e.err)
}

func (e *documentsError) Unwrap() error { return e.err }

// installedNodes lists the nodes that take part in a rotation: every Machine of the Cluster,
// workers included, that is not being deleted and whose ChalkosConfig reports it installed; with
// workersOnly, the workers among them, whose node certificates the control plane renews. They are
// sorted by name, with the documents of the current spec.files and its ChalkosConfig's files,
// which may differ from those it was installed with. The rotation reads its fields from them, as
// the service-account key's finish reads serviceAccount.maxTokenExpirationSeconds; a change of
// such a field every node holds alike holds new Machines (FixedFieldChanged), not the rotation.
// A Machine whose installed node does not answer takes part, so that the rotation waits for it.
// wait is what keeps the step from running, as it follows "waits for ": an install that runs,
// built from the secrets as they were; an installed Machine without an InternalIP to reach its
// node at; a Machine whose ChalkosConfig is gone. It is empty when nothing does. bad are the
// Machines whose documents cannot be built, sorted by name, which nodes leaves out: a rotation
// holds on any of them, while the renewal reports them and goes on with the others.
func (r *ChalkosControlPlaneReconciler) installedNodes(ctx context.Context, s *scope, workersOnly bool) (nodes []rotation.Node, wait string, bad []*documentsError, err error) {
	inCluster := client.MatchingLabels{clusterv1.ClusterNameLabel: s.cluster.Name}
	var machines clusterv1.MachineList
	if err := r.APIReader.List(ctx, &machines, client.InNamespace(s.cluster.Namespace), inCluster); err != nil {
		return nil, "", nil, err
	}
	var cfgList bootstrapv1.ChalkosConfigList
	if err := r.APIReader.List(ctx, &cfgList, client.InNamespace(s.cluster.Namespace), inCluster); err != nil {
		return nil, "", nil, err
	}
	cfgs := map[string]*bootstrapv1.ChalkosConfig{}
	for i := range cfgList.Items {
		cfgs[cfgList.Items[i].Name] = &cfgList.Items[i]
	}
	var running, unaddressed, missing []string
	for i := range machines.Items {
		m := &machines.Items[i]
		ref := m.Spec.Bootstrap.ConfigRef
		if !m.DeletionTimestamp.IsZero() || ref.APIGroup != bootstrapv1.GroupVersion.Group || ref.Kind != "ChalkosConfig" || workersOnly && util.IsControlPlaneMachine(m) {
			continue
		}
		cfg := cfgs[ref.Name]
		if cfg == nil {
			// A ChalkosConfig that does not carry the Cluster's label yet is read by its name.
			cfg = &bootstrapv1.ChalkosConfig{}
			switch err := r.APIReader.Get(ctx, client.ObjectKey{Namespace: m.Namespace, Name: ref.Name}, cfg); {
			case apierrors.IsNotFound(err):
				missing = append(missing, m.Name)
				continue
			case err != nil:
				return nil, "", nil, err
			}
		}
		if !ptr.Deref(cfg.Status.Installed, false) {
			if c := conditions.Get(cfg, bootstrapv1.InstalledCondition); c != nil && c.Reason == bootstrapv1.InstallRunningReason {
				running = append(running, cfg.Name)
			}
			continue
		}
		addr := machineutil.InternalIP(m)
		if addr == "" {
			unaddressed = append(unaddressed, m.Name)
			continue
		}
		typ := documents.Worker
		if util.IsControlPlaneMachine(m) {
			typ = documents.ControlPlane
		}
		dm := documents.ClusterMachine(s.cluster, m.Name, typ, m.Spec.Version)
		dm.ProviderID = m.Spec.ProviderID
		docs, err := documents.For(dm, s.cp.Spec.Files, cfg.Spec.Files)
		if err != nil {
			bad = append(bad, &documentsError{machine: m.Name, err: err})
			continue
		}
		nodes = append(nodes, rotation.Node{Name: m.Name, Address: addr, Documents: docs})
	}
	// The driver takes the control planes in turn in the order passed, which must not change
	// from one step to the next.
	slices.SortFunc(nodes, func(a, b rotation.Node) int { return cmp.Compare(a.Name, b.Name) })
	slices.SortFunc(bad, func(a, b *documentsError) int { return cmp.Compare(a.machine, b.machine) })
	switch {
	case len(missing) > 0:
		wait = fmt.Sprintf("the ChalkosConfig of the %s, which is not found", names("Machine", missing))
	case len(unaddressed) > 0:
		wait = fmt.Sprintf("the installed %s to report an InternalIP", names("Machine", unaddressed))
	case len(running) > 0:
		wait = "the install of the " + names("ChalkosConfig", running)
	}
	return nodes, wait, bad, nil
}

// names is the noun, plural for more than one, followed by the names, sorted, at most three.
func names(noun string, ns []string) string {
	if len(ns) > 1 {
		noun += "s"
	}
	slices.Sort(ns)
	return noun + " " + logutil.ListToString(ns, func(n string) string { return n }, 3)
}

// driver is the rotation Driver of the Cluster, made on first use and kept across reconciles.
func (r *ChalkosControlPlaneReconciler) driver(cluster *clusterv1.Cluster) *rotation.Driver {
	r.driversMu.Lock()
	defer r.driversMu.Unlock()
	if d := r.drivers[cluster.UID]; d != nil {
		return d
	}
	log := ctrl.Log.WithName("rotation").WithValues("Cluster", client.ObjectKeyFromObject(cluster).String())
	d := &rotation.Driver{
		Layers:  layers.All(),
		Client:  node.ClientName,
		Timeout: rotationTimeout,
		Say:     func(format string, args ...any) { log.Info(strings.TrimSpace(fmt.Sprintf(format, args...))) },
	}
	if r.drivers == nil {
		r.drivers = map[types.UID]*rotation.Driver{}
	}
	r.drivers[cluster.UID] = d
	return d
}

// forgetDriver drops the rotation Driver of the Cluster of the UID.
func (r *ChalkosControlPlaneReconciler) forgetDriver(uid types.UID) {
	r.driversMu.Lock()
	defer r.driversMu.Unlock()
	delete(r.drivers, uid)
}

// rotationFinished logs and records as events what the end of the rotation left.
func (r *ChalkosControlPlaneReconciler) rotationFinished(ctx context.Context, s *scope, c *rotationChoice, f *rotation.Finished) {
	msg := fmt.Sprintf("The rotation %s of the %s is finished: %s", c.id, c.kind.Name(), f.State)
	if f.Advice != "" {
		msg += ". " + f.Advice
	}
	ctrl.LoggerFrom(ctx).Info(msg, "rotation", c.id, "pruned", f.Pruned)
	machineutil.Event(r.Recorder, s.cp, nil, corev1.EventTypeNormal, "RotationFinished", "Rotate", "%s", machineutil.Truncate(msg))
	for _, failed := range f.PruneFailed {
		machineutil.Event(r.Recorder, s.cp, nil, corev1.EventTypeWarning, "PruneRevokedFailed", "Rotate", "%s", machineutil.Truncate(failed))
	}
}

// stepError is a failed step's error as the Rotating condition says it, the same from pass to
// pass: node.ConditionError's, after the name of the node it is about.
func stepError(err error) string {
	msg := node.ConditionError(err)
	var ne *sdk.NodeError
	if errors.As(err, &ne) && !strings.Contains(msg, ne.Node) {
		return ne.Node + ": " + msg
	}
	return msg
}

// heldCondition is the Rotating condition of a rotation held by what, which follows its name:
// true with the reason while it runs, false before it begins, unknown for an internal error.
func heldCondition(c *rotationChoice, runs bool, reason, what string) metav1.Condition {
	cond := metav1.Condition{Type: controlplanev1.RotatingCondition, Status: metav1.ConditionTrue, Reason: reason}
	switch {
	case reason == controlplanev1.RotatingInternalErrorReason:
		cond.Status = metav1.ConditionUnknown
	case !runs:
		cond.Status, cond.Reason = metav1.ConditionFalse, controlplanev1.NotRotatingReason
	}
	cond.Message = machineutil.Truncate(fmt.Sprintf("The rotation %s of the %s %s", c.id, c.kind.Name(), what) + removedNote(c))
	return cond
}

// rotatingCondition is the Rotating condition of a rotation that runs after its step: what it
// waits for, or the phase it moves on in.
func rotatingCondition(c *rotationChoice, p rotation.Progress) metav1.Condition {
	cond := metav1.Condition{Type: controlplanev1.RotatingCondition, Status: metav1.ConditionTrue, Reason: controlplanev1.RotatingReason}
	name := c.kind.Name()
	switch w := p.WaitingFor; {
	case w.Proceed != nil:
		cond.Reason = controlplanev1.RotationWaitingForProceedReason
		cond.Message = fmt.Sprintf("The rotation %s of the %s paused after its %s phase; set its proceed to %s to go on", c.id, name, w.Proceed.Phase, w.Proceed.Next)
		if len(w.Proceed.Notes) > 0 {
			cond.Message += ": " + strings.Join(w.Proceed.Notes, "; ")
		}
	case w.Guard != nil:
		cond.Reason = controlplanev1.RotationWaitingForGuardReason
		cond.Message = fmt.Sprintf("The rotation %s of the %s waits before its finish: %s", c.id, name, w.Guard.Reason)
	case len(w.Nodes) > 0:
		cond.Reason = controlplanev1.RotationWaitingForNodesReason
		cond.Message = fmt.Sprintf("The rotation %s of the %s waits for %s", c.id, name, nodesWaiting(w.Nodes))
	case p.Rotation != nil:
		cond.Message = fmt.Sprintf("The rotation %s of the %s is in its %s phase", c.id, name, p.Rotation.Phase)
	}
	cond.Message = machineutil.Truncate(cond.Message + removedNote(c))
	return cond
}

// removedNote says, for a rotation whose entry is gone from spec.rotations, that it goes on.
func removedNote(c *rotationChoice) string {
	if !c.removed {
		return ""
	}
	return "; its entry is gone from spec.rotations, which does not stop it: add the entry again to set its proceed"
}

// nodesWaiting says what the first node waited for is waited for, why its last look did not pass,
// and which other nodes the rotation waits for.
func nodesWaiting(waits []rotation.NodeWait) string {
	w := waits[0]
	msg := w.What
	if w.Err != nil {
		msg += " (" + node.ConditionError(w.Err) + ")"
	}
	if len(waits) > 1 {
		names := make([]string, 0, len(waits)-1)
		for _, o := range waits[1:] {
			names = append(names, o.Node)
		}
		msg += "; also waiting for " + logutil.ListToString(names, func(n string) string { return n }, 3)
	}
	return msg
}

// mirrorRotation sets status.rotation and status.rotations from the rotation the secrets record
// and the provider's record of it, which the secrets Secret holds, so a lost status comes back
// from the Secret. waiting is what the rotation waits for, as the Rotating condition says it. A
// rotation the provider did not begin has no id or source: status.rotation stays unset for it,
// and the Rotating condition reports it.
func mirrorRotation(cp *controlplanev1.ChalkosControlPlane, rot *clustersecrets.Rotation, rec secrets.Record, waiting string) {
	cp.Status.Rotations = nil
	for _, o := range rec.Outcomes {
		cp.Status.Rotations = append(cp.Status.Rotations, controlplanev1.RotationOutcome{
			ID: o.ID, Kind: controlplanev1.RotationKind(o.Kind), Source: controlplanev1.RotationSource(o.Source),
			FinishedAt: metav1.NewTime(o.FinishedAt.Truncate(time.Second)),
		})
	}
	run := rec.Running
	if run == nil || !run.Is(rot) {
		cp.Status.Rotation = nil
		return
	}
	cp.Status.Rotation = &controlplanev1.ChalkosControlPlaneRotationStatus{
		ID: run.ID, Kind: controlplanev1.RotationKind(run.Kind), Phase: controlplanev1.RotationPhase(rot.Phase),
		Applied: ptr.To(rot.Applied), WaitingFor: machineutil.Truncate(waiting),
		StartedAt: metav1.NewTime(rot.Begun.Truncate(time.Second)), Source: controlplanev1.RotationSource(run.Source),
	}
}
