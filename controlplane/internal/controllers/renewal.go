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

// renewalReads bounds how many workers' node certificates are read at once.
const renewalReads = 10

// renewAt is when the controller renews a node certificate that expires at notAfter: once two
// thirds of a node certificate's lifetime, pki.LeafValidity, have passed, as chalkd renews its own
// (pki.RenewAt). The node's Status reports the expiry alone, so the lifetime is the one the node
// CA issues with.
func renewAt(notAfter time.Time) time.Time {
	return notAfter.Add(-pki.LeafValidity / 3)
}

// reconcileRenewal renews the node certificates of the cluster's workers, and returns when to look
// again. A worker's chalkd renews its certificate through the cluster's endpoint, on chalkd's port,
// which a load balancer that forwards only the API server's port does not reach; the controller
// holds the node CA and reaches every node, so it issues a worker due for renewal a new node
// certificate and delivers it, as chalkctl node renew does. Control planes sign their own and are
// left out.
//
// It looks at most every renewalCheck, or earlier when a certificate falls due, and every
// renewalRetry while one fails; in between it reads and writes nothing. It does not run in a pass
// that took another step, nor while a rotation of the OS CA or the node CA runs, whose refresh
// hands every node a certificate of the node CA it issues with. A worker the control planes list as
// revoked, or whose revocation the secrets record as not refreshed, is not renewed, nor is any
// while no control plane says which workers are revoked. The NodeCertificatesRenewed condition
// names the workers whose renewal failed; a worker that does not answer is no failure and is read
// again at the next look. A failure holds no other step.
func (r *ChalkosControlPlaneReconciler) reconcileRenewal(ctx context.Context, s *scope, sec clustersecrets.Secrets) (ctrl.Result, error) {
	if s.stepped {
		return ctrl.Result{}, nil
	}
	now := r.clock().Now()
	if next := r.nextRenewal(s.cluster.UID); now.Before(next) {
		return ctrl.Result{RequeueAfter: next.Sub(now)}, nil
	}
	if rot := sec.Rotation; rot != nil && (rot.Kind == clustersecrets.RotateOSCA || rot.Kind == clustersecrets.RotateNodeCA) {
		// The rotation's own requeues look again once it is finished.
		return ctrl.Result{}, nil
	}
	log := ctrl.LoggerFrom(ctx)
	var failures []string
	done := func(next time.Time) ctrl.Result {
		cond := metav1.Condition{Type: controlplanev1.NodeCertificatesRenewedCondition, Status: metav1.ConditionTrue, Reason: controlplanev1.NodeCertificatesRenewedReason}
		if len(failures) > 0 {
			msg := "Renewing the node certificates of the workers failed: " + strings.Join(failures, "; ")
			cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, controlplanev1.NodeCertificateRenewalFailedReason, machineutil.Truncate(msg)
			machineutil.Event(r.Recorder, s.cp, nil, corev1.EventTypeWarning, "NodeCertificateRenewalFailed", "RenewNodeCertificate", "%s", cond.Message)
			next = sooner(next, now.Add(renewalRetry))
		}
		s.renewed = &cond
		r.setNextRenewal(s.cluster.UID, next)
		return ctrl.Result{RequeueAfter: next.Sub(now)}
	}

	nodes, _, err := r.installedNodes(ctx, s, true)
	if docsErr := (*documentsError)(nil); errors.As(err, &docsErr) {
		failures = append(failures, err.Error())
		return done(now.Add(renewalCheck)), nil
	} else if err != nil {
		return ctrl.Result{}, err
	}
	expiries := make([]time.Time, len(nodes))
	readErrs := make([]error, len(nodes))
	var g errgroup.Group
	g.SetLimit(renewalReads)
	for i, n := range nodes {
		g.Go(func() error {
			callCtx, cancel := context.WithTimeout(ctx, r.readTimeout())
			defer cancel()
			expiries[i], readErrs[i] = r.Node.NodeCertificateExpiry(callCtx, n.Address, sec, n.Name)
			return nil
		})
	}
	_ = g.Wait()

	next := now.Add(renewalCheck)
	var revoked map[string]bool
	var revokedErr error
	for i, n := range nodes {
		exp, err := expiries[i], readErrs[i]
		switch {
		case unreachable(err):
			// MachineHealthCheck watches a worker that is down; the next check reads it again.
			log.Info("The worker does not answer; reading its node certificate's expiry at the next check", "machine", n.Name, "error", err.Error())
			continue
		case err != nil:
			log.Info("Reading the node certificate's expiry failed", "machine", n.Name, "error", err.Error())
			failures = append(failures, readFailure(n.Name, err))
			continue
		case exp.IsZero():
			// A node that does not report its expiry is not renewed.
			continue
		case now.Before(renewAt(exp)):
			next = sooner(next, renewAt(exp))
			continue
		}
		if revoked == nil && revokedErr == nil {
			revoked, revokedErr = r.revokedNodes(ctx, s, sec)
		}
		switch {
		case revokedErr != nil:
			failures = append(failures, fmt.Sprintf("%s: cannot tell whether it is revoked: %v", n.Name, revokedErr))
			continue
		case revoked[n.Name]:
			log.Info("Not renewing the node certificate of a revoked worker", "machine", n.Name)
			continue
		}
		notAfter, err := r.renewNode(ctx, sec, n.Name, n.Address, sdk.NodeNames(n.Name, n.Documents), exp, now)
		if unreachable(err) {
			log.Info("The worker does not answer; renewing its node certificate at the next check", "machine", n.Name, "error", err.Error())
			continue
		}
		if err != nil {
			log.Info("Renewing the node certificate failed", "machine", n.Name, "error", err.Error())
			failures = append(failures, fmt.Sprintf("%s: %s", n.Name, node.ConditionError(err)))
			continue
		}
		msg := fmt.Sprintf("Renewed the node certificate of the worker %s, which expired %s; the new one expires %s",
			n.Name, exp.UTC().Format(time.RFC3339), notAfter.UTC().Format(time.RFC3339))
		log.Info(msg, "machine", n.Name)
		machineutil.Event(r.Recorder, s.cp, nil, corev1.EventTypeNormal, "NodeCertificateRenewed", "RenewNodeCertificate", "%s", msg)
	}
	return done(next), nil
}

// readFailure says why the expiry of the node certificate of the worker name could not be read;
// for a certificate that expired, also how to renew it.
func readFailure(name string, err error) string {
	msg := fmt.Sprintf("%s: reading its expiry: %s", name, node.ConditionError(err))
	if invalid := (x509.CertificateInvalidError{}); errors.As(err, &invalid) && invalid.Reason == x509.Expired {
		msg += "; renew it with chalkctl node renew " + name
	}
	return msg
}

// unreachable tells whether err says the node did not answer, which the controller does not report
// as a failed renewal, rather than that it refused: a certificate that does not verify, as one that
// expired, is a refusal, and needs chalkctl node renew.
func unreachable(err error) bool {
	if !node.Unreachable(err) {
		return false
	}
	var invalid x509.CertificateInvalidError
	var unknown x509.UnknownAuthorityError
	var hostname x509.HostnameError
	return !errors.As(err, &invalid) && !errors.As(err, &unknown) && !errors.As(err, &hostname)
}

// renewNode issues the node name at addr a node certificate for names from the node CA of sec at
// now, delivers it and returns when it expires. It refuses when the node CA would cap the new
// certificate at the old one's expiry, old: only a rotation of the node CA renews it then.
func (r *ChalkosControlPlaneReconciler) renewNode(ctx context.Context, sec clustersecrets.Secrets, name, addr string, names pki.NodeNames, old, now time.Time) (time.Time, error) {
	nodeCA, err := pki.ParseCertificate([]byte(sec.NodeCA.Certificate))
	if err != nil {
		return time.Time{}, fmt.Errorf("the node CA: %w", err)
	}
	if !nodeCA.NotAfter.After(old) {
		return time.Time{}, fmt.Errorf("the node CA expires %s, before a new node certificate would outlast the current one; rotate the node CA",
			nodeCA.NotAfter.UTC().Format(time.DateOnly))
	}
	cert, err := pki.IssueNode(sec.NodeCA, names, now)
	if err != nil {
		return time.Time{}, err
	}
	leaf, err := pki.ParseCertificate([]byte(cert.Certificate))
	if err != nil {
		return time.Time{}, err
	}
	callCtx, cancel := context.WithTimeout(ctx, r.readTimeout())
	defer cancel()
	warnings, err := r.Node.DeliverNodeCertificate(callCtx, addr, sec, name, cert)
	if err != nil {
		return time.Time{}, err
	}
	for _, w := range warnings {
		ctrl.LoggerFrom(ctx).Info("The node warns about its new node certificate", "machine", name, "warning", w)
	}
	return leaf.NotAfter, nil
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

// nextRenewal is when to look at the workers' node certificates of the Cluster of the UID next;
// zero before the controller looked.
func (r *ChalkosControlPlaneReconciler) nextRenewal(uid types.UID) time.Time {
	r.renewalsMu.Lock()
	defer r.renewalsMu.Unlock()
	return r.renewals[uid]
}

// setNextRenewal records when to look at the workers' node certificates of the Cluster of the UID
// next.
func (r *ChalkosControlPlaneReconciler) setNextRenewal(uid types.UID, next time.Time) {
	r.renewalsMu.Lock()
	defer r.renewalsMu.Unlock()
	if r.renewals == nil {
		r.renewals = map[types.UID]time.Time{}
	}
	r.renewals[uid] = next
}

// forgetRenewal drops when to look at the workers' node certificates of the Cluster of the UID.
func (r *ChalkosControlPlaneReconciler) forgetRenewal(uid types.UID) {
	r.renewalsMu.Lock()
	defer r.renewalsMu.Unlock()
	delete(r.renewals, uid)
}
