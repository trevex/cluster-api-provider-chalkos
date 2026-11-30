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
	"errors"
	"fmt"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"

	kubernetesv1 "github.com/trevex/chalkos/pkg/api/kubernetes/v1"
	"github.com/trevex/chalkos/pkg/clustersecrets"
	chalkoslayers "github.com/trevex/chalkos/pkg/layers"
	"github.com/trevex/chalkos/pkg/pki"
	"github.com/trevex/chalkos/pkg/sdk"
	sdkkubernetes "github.com/trevex/chalkos/pkg/sdk/layers/kubernetes"

	controlplanev1 "github.com/trevex/cluster-api-provider-chalkos/controlplane/api/v1alpha1"
	"github.com/trevex/cluster-api-provider-chalkos/internal/machineutil"
	"github.com/trevex/cluster-api-provider-chalkos/pkg/node"
)

// renewalCheck is the longest the controller goes without looking at the workers' node
// certificates.
const renewalCheck = time.Hour

// renewalRetry is how soon the controller looks again after a worker's node certificate could not
// be read or renewed.
const renewalRetry = 5 * time.Minute

// renewalCalls bounds how many workers the controller reads and renews at once.
const renewalCalls = 10

// renewalLead is how long before chalkd's own renewal point the controller renews, so that it
// renews first and a worker's chalkd never tries the cluster's endpoint.
const renewalLead = 24 * time.Hour

// renewAt is when the controller renews a node certificate that expires at notAfter: renewalLead
// before two thirds of a node certificate's lifetime, pki.LeafValidity, have passed, which is when
// chalkd renews its own (pki.RenewAt). The node's Status reports the expiry alone, so the lifetime
// is the one the node CA issues with.
func renewAt(notAfter time.Time) time.Time {
	return notAfter.Add(-pki.LeafValidity/3 - renewalLead)
}

// renewalState is what the controller keeps between its looks at the workers of one Cluster.
type renewalState struct {
	// next is when to look next.
	next time.Time
	// capped are the workers whose renewal the node CA's expiry stops, which were reported.
	capped map[string]bool
}

// outcome is what one look did with one worker.
type outcome int

const (
	// skipped: not due, of an unknown expiry, revoked or unreachable; logged when it matters.
	skipped outcome = iota
	renewed
	failed
	// capped: the node CA expires before a new certificate would outlast the current one.
	capped
)

// workerResult is what one look found and did for one worker.
type workerResult struct {
	outcome outcome
	// due is when the worker's certificate falls due, for one not due yet; zero otherwise.
	due time.Time
	// expires is the current certificate's expiry; notAfter the new one's, once renewed.
	expires, notAfter time.Time
	// failure says why the renewal failed, as the condition names it.
	failure string
	// log is a line to log for a skip that matters; empty for none.
	log string
	err error
}

// reconcileRenewal renews the node certificates of the cluster's workers, and returns when to look
// again. A worker's chalkd renews its certificate through the cluster's endpoint, on chalkd's port,
// which a load balancer that forwards only the API server's port does not reach; the controller
// holds the node CA and reaches every node, so it issues a worker due for renewal a new node
// certificate and delivers it, as chalkctl node renew does. Control planes sign their own and are
// left out.
//
// It looks every renewalCheck, or earlier when a certificate falls due, and after renewalRetry
// while one fails; in between it reads and writes nothing. It does not run in a pass that took
// another step, nor while a rotation of the OS CA or the node CA runs, whose refresh hands every
// node a certificate of the node CA it issues with. A worker the control planes list as revoked, or
// whose revocation the secrets record as not refreshed, is not renewed, nor is any while no control
// plane says which workers are revoked. Workers are read and renewed concurrently.
//
// The NodeCertificatesRenewed condition names the workers whose renewal failed; a failure holds no
// other step. A worker that does not answer is no failure: MachineHealthCheck watches it, and the
// next look reads it again (see unreachable). A worker whose renewal the node CA's expiry stops is
// no failure either: the condition notes it and a Warning event reports it once.
func (r *ChalkosControlPlaneReconciler) reconcileRenewal(ctx context.Context, s *scope, sec clustersecrets.Secrets) (ctrl.Result, error) {
	if s.stepped {
		return ctrl.Result{}, nil
	}
	now := r.clock().Now()
	state := r.renewalState(s.cluster.UID)
	if now.Before(state.next) {
		return ctrl.Result{RequeueAfter: state.next.Sub(now)}, nil
	}
	if rot := sec.Rotation; rot != nil && (rot.Kind == clustersecrets.RotateOSCA || rot.Kind == clustersecrets.RotateNodeCA) {
		// The rotation's own requeues look again once it is finished.
		return ctrl.Result{}, nil
	}
	log := ctrl.LoggerFrom(ctx)
	nodes, _, bad, err := r.installedNodes(ctx, s, true)
	if err != nil {
		return ctrl.Result{}, err
	}
	// A worker whose documents cannot be built is reported; the others are renewed.
	var failures []string
	for _, b := range bad {
		log.Info("The worker's documents cannot be built; not renewing its node certificate", "machine", b.machine, "error", b.err.Error())
		failures = append(failures, b.machine+": its documents cannot be built: "+b.err.Error())
	}
	// The revoked nodes are read before the workers, as they read the scope's statuses, which are
	// not for concurrent use; they matter only once a worker is due.
	var revoked map[string]bool
	var revokedErr error
	if len(nodes) > 0 {
		revoked, revokedErr = r.revokedNodes(ctx, s, sec)
	}
	results := make([]workerResult, len(nodes))
	var g errgroup.Group
	g.SetLimit(renewalCalls)
	for i, n := range nodes {
		g.Go(func() error {
			results[i] = r.renewWorker(ctx, sec, n.Name, n.Address, sdk.NodeNames(n.Name, n.Documents), now, revoked, revokedErr)
			return nil
		})
	}
	_ = g.Wait()

	next := now.Add(renewalCheck)
	var cappedNames []string
	for i, res := range results {
		name := nodes[i].Name
		switch res.outcome {
		case skipped:
			if !res.due.IsZero() {
				next = sooner(next, res.due)
			}
			if res.log != "" {
				log.Info(res.log, "machine", name, "error", errText(res.err))
			}
		case failed:
			log.Info("Renewing the node certificate failed", "machine", name, "error", errText(res.err))
			failures = append(failures, name+": "+res.failure)
		case capped:
			cappedNames = append(cappedNames, name)
			if !state.capped[name] {
				msg := fmt.Sprintf("Not renewing the node certificate of the worker %s: %s", name, res.failure)
				log.Info(msg, "machine", name)
				machineutil.Event(r.Recorder, s.cp, nil, corev1.EventTypeWarning, "NodeCertificateNotRenewable", "RenewNodeCertificate", "%s", msg)
			}
		case renewed:
			msg := fmt.Sprintf("Renewed the node certificate of the worker %s, which expired %s; the new one expires %s",
				name, res.expires.UTC().Format(time.RFC3339), res.notAfter.UTC().Format(time.RFC3339))
			log.Info(msg, "machine", name)
			machineutil.Event(r.Recorder, s.cp, nil, corev1.EventTypeNormal, "NodeCertificateRenewed", "RenewNodeCertificate", "%s", msg)
		}
	}
	return r.renewalDone(s, state, now, next, failures, cappedNames, sec), nil
}

// renewalDone sets the NodeCertificatesRenewed condition from the failures and the workers the
// node CA caps, records the state of the look, and returns when to look next: at next, or after
// renewalRetry while a renewal fails.
func (r *ChalkosControlPlaneReconciler) renewalDone(s *scope, state renewalState, now, next time.Time, failures, cappedNames []string, sec clustersecrets.Secrets) ctrl.Result {
	cond := metav1.Condition{Type: controlplanev1.NodeCertificatesRenewedCondition, Status: metav1.ConditionTrue, Reason: controlplanev1.NodeCertificatesRenewedReason}
	if len(cappedNames) > 0 {
		cond.Message = fmt.Sprintf("The node CA expires %s, so the node certificates of the %s are not renewed; rotate the node CA",
			nodeCAExpiry(sec), names("worker", cappedNames))
	}
	if len(failures) > 0 {
		msg := "Renewing the node certificates of the workers failed: " + strings.Join(failures, "; ")
		if cond.Message != "" {
			msg += ". " + cond.Message
		}
		cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, controlplanev1.NodeCertificateRenewalFailedReason, msg
		machineutil.Event(r.Recorder, s.cp, nil, corev1.EventTypeWarning, "NodeCertificateRenewalFailed", "RenewNodeCertificate", "%s", machineutil.Truncate(msg))
		next = sooner(next, now.Add(renewalRetry))
	}
	cond.Message = machineutil.Truncate(cond.Message)
	s.renewed = &cond
	state.next = next
	state.capped = map[string]bool{}
	for _, name := range cappedNames {
		state.capped[name] = true
	}
	r.setRenewalState(s.cluster.UID, state)
	return ctrl.Result{RequeueAfter: next.Sub(now)}
}

// nodeCAExpiry is the date the node CA of sec expires, as the condition says it.
func nodeCAExpiry(sec clustersecrets.Secrets) string {
	ca, err := pki.ParseCertificate([]byte(sec.NodeCA.Certificate))
	if err != nil {
		return "soon"
	}
	return "on " + ca.NotAfter.UTC().Format(time.DateOnly)
}

// renewWorker reads the expiry of the node certificate of the worker name at addr and, once it is
// due at now and the worker is not revoked, issues it a certificate for names from the node CA of
// sec and delivers it. It writes nothing but its result, so that several run at once.
func (r *ChalkosControlPlaneReconciler) renewWorker(ctx context.Context, sec clustersecrets.Secrets, name, addr string, names pki.NodeNames, now time.Time, revoked map[string]bool, revokedErr error) workerResult {
	readCtx, cancel := context.WithTimeout(ctx, r.readTimeout())
	exp, err := r.Node.NodeCertificateExpiry(readCtx, addr, sec, name)
	cancel()
	switch {
	case unreachable(err):
		return workerResult{log: "The worker does not answer; reading its node certificate's expiry at the next check", err: err}
	case err != nil:
		return workerResult{outcome: failed, failure: "reading its expiry: " + refusal(name, err), err: err}
	case exp.IsZero():
		// A node that does not report its expiry is not renewed.
		return workerResult{}
	case now.Before(renewAt(exp)):
		return workerResult{due: renewAt(exp)}
	case revokedErr != nil:
		return workerResult{outcome: failed, failure: "cannot tell whether it is revoked: " + revokedErr.Error(), err: revokedErr}
	case revoked[name]:
		return workerResult{log: "Not renewing the node certificate of a revoked worker"}
	}
	nodeCA, err := pki.ParseCertificate([]byte(sec.NodeCA.Certificate))
	if err != nil {
		return workerResult{outcome: failed, failure: "the node CA does not parse", err: err}
	}
	if !nodeCA.NotAfter.After(exp) {
		return workerResult{outcome: capped, failure: fmt.Sprintf("the node CA expires on %s, before a new node certificate would outlast the current one; rotate the node CA",
			nodeCA.NotAfter.UTC().Format(time.DateOnly))}
	}
	cert, err := pki.IssueNode(sec.NodeCA, names, now)
	if err != nil {
		return workerResult{outcome: failed, failure: "issuing its certificate: " + err.Error(), err: err}
	}
	leaf, err := pki.ParseCertificate([]byte(cert.Certificate))
	if err != nil {
		return workerResult{outcome: failed, failure: "issuing its certificate: " + err.Error(), err: err}
	}
	deliverCtx, cancel := context.WithTimeout(ctx, machineutil.HookCallTimeout)
	defer cancel()
	warnings, err := r.Node.DeliverNodeCertificate(deliverCtx, addr, sec, name, cert)
	switch {
	case unreachable(err):
		return workerResult{log: "The worker does not answer; renewing its node certificate at the next check", err: err}
	case err != nil:
		return workerResult{outcome: failed, failure: refusal(name, err), err: err}
	}
	for _, w := range warnings {
		ctrl.LoggerFrom(ctx).Info("The node warns about its new node certificate", "machine", name, "warning", w)
	}
	return workerResult{outcome: renewed, expires: exp, notAfter: leaf.NotAfter}
}

// errText is err's text for a log line; empty for none.
func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// x509Error is the certificate verification error in err's chain; nil when there is none.
func x509Error(err error) error {
	var invalid x509.CertificateInvalidError
	var unknown x509.UnknownAuthorityError
	var hostname x509.HostnameError
	switch {
	case errors.As(err, &invalid):
		return invalid
	case errors.As(err, &unknown):
		return unknown
	case errors.As(err, &hostname):
		return hostname
	}
	return nil
}

// unreachable tells whether err says the worker did not answer, which the controller does not
// report as a failed renewal, rather than that it refused. One rule decides: an error that
// node.Unreachable counts, a node that does not answer, answers in maintenance mode
// (sdk.ErrNotInstalled) or as another node (sdk.ErrOtherNode), is unreachable unless a certificate
// verification error is in its chain, as for a certificate that expired, which is a refusal.
func unreachable(err error) bool {
	return node.Unreachable(err) && x509Error(err) == nil
}

// refusal says why the worker name refused, as the condition names it. A certificate verification
// error reads as a fixed phrase: its text holds the time of the check, which would change the
// condition at each look.
func refusal(name string, err error) string {
	var invalid x509.CertificateInvalidError
	switch x := x509Error(err); {
	case x == nil:
		return node.ConditionError(err)
	case errors.As(x, &invalid) && invalid.Reason == x509.Expired:
		return "its node certificate expired; renew it with chalkctl node renew " + name
	case errors.As(x, new(x509.HostnameError)):
		return "the address serves another node's certificate"
	}
	return "its certificate does not verify against the OS CAs"
}
// revokedNodes are the nodes not to renew: those the control planes list as revoked, read once per
// reconcile, and those whose revocation the secrets record as not refreshed, which the list may
// have dropped. It fails while no control plane says which nodes are revoked.
func (r *ChalkosControlPlaneReconciler) revokedNodes(ctx context.Context, s *scope, sec clustersecrets.Secrets) (map[string]bool, error) {
	byName := map[string]*clusterv1.Machine{}
	var cps []string
	for i := range s.machines {
		m := &s.machines[i]
		if machineutil.InternalIP(m) != "" {
			byName[m.Name] = m
			cps = append(cps, m.Name)
		}
	}
	list, err := sdkkubernetes.RevokedNodes(ctx, cps, func(ctx context.Context, name string) (*kubernetesv1.StatusResponse, error) {
		return r.nodeStatus(ctx, s, byName[name], sec)
	})
	if err != nil {
		return nil, err
	}
	revoked := map[string]bool{}
	for name := range list {
		revoked[name] = true
	}
	for _, name := range sec.UnrefreshedOf(chalkoslayers.Kubernetes) {
		revoked[name] = true
	}
	return revoked, nil
}

// sooner is the earlier of a and b.
func sooner(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

// renewalState is the state of the last look at the workers of the Cluster of the UID; zero before
// the controller looked.
func (r *ChalkosControlPlaneReconciler) renewalState(uid types.UID) renewalState {
	r.renewalsMu.Lock()
	defer r.renewalsMu.Unlock()
	return r.renewals[uid]
}

// nextRenewal is when to look at the workers' node certificates of the Cluster of the UID next;
// zero before the controller looked.
func (r *ChalkosControlPlaneReconciler) nextRenewal(uid types.UID) time.Time {
	return r.renewalState(uid).next
}

// setRenewalState records the state of a look at the workers of the Cluster of the UID.
func (r *ChalkosControlPlaneReconciler) setRenewalState(uid types.UID, state renewalState) {
	r.renewalsMu.Lock()
	defer r.renewalsMu.Unlock()
	if r.renewals == nil {
		r.renewals = map[types.UID]renewalState{}
	}
	r.renewals[uid] = state
}

// forgetRenewal drops the state of the looks at the workers of the Cluster of the UID.
func (r *ChalkosControlPlaneReconciler) forgetRenewal(uid types.UID) {
	r.renewalsMu.Lock()
	defer r.renewalsMu.Unlock()
	delete(r.renewals, uid)
}
