//go:build e2e || e2e_ha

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
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util"

	nodev1 "github.com/trevex/chalkos/pkg/api/node/v1"
	kpki "github.com/trevex/chalkos/pkg/kubernetes/pki"
	"github.com/trevex/chalkos/pkg/sdk"
	"github.com/trevex/chalkos/pkg/sdk/rotation"

	controlplanev1 "github.com/trevex/cluster-api-provider-chalkos/controlplane/api/v1alpha1"
	"github.com/trevex/cluster-api-provider-chalkos/pkg/node"
)

// rotate adds the rotation of the id to the ChalkosControlPlane's spec.rotations, or raises the
// proceed of the entry of that id.
func (l *lab) rotate(ctx context.Context, id string, kind controlplanev1.RotationKind, proceed controlplanev1.RotationProceed) {
	l.t.Helper()
	cp := &controlplanev1.ChalkosControlPlane{}
	if err := l.c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: clusterName}, cp); err != nil {
		l.t.Fatal(err)
	}
	original := cp.DeepCopy()
	if i := slices.IndexFunc(cp.Spec.Rotations, func(r controlplanev1.ChalkosControlPlaneRotation) bool { return r.ID == id }); i >= 0 {
		cp.Spec.Rotations[i].Proceed = proceed
	} else {
		cp.Spec.Rotations = append(cp.Spec.Rotations, controlplanev1.ChalkosControlPlaneRotation{ID: id, Kind: kind, Proceed: proceed})
	}
	if err := l.c.Patch(ctx, cp, client.MergeFrom(original)); err != nil {
		l.t.Fatal(err)
	}
}

// waitForRotation waits until done holds for the ChalkosControlPlane, logging its Rotating
// condition as it changes, and returns it.
func (l *lab) waitForRotation(ctx context.Context, what string, timeout time.Duration, done func(*controlplanev1.ChalkosControlPlane) bool) *controlplanev1.ChalkosControlPlane {
	l.t.Helper()
	cp := &controlplanev1.ChalkosControlPlane{}
	l.waitFor(ctx, what, timeout, func(ctx context.Context) (bool, string, error) {
		if err := l.c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: clusterName}, cp); err != nil {
			return false, "", err
		}
		return done(cp), conditionsSummary(cp.Status.Conditions, controlplanev1.RotatingCondition), nil
	})
	return cp
}

// rotated tells whether status.rotations records the rotation of the id as finished.
func rotated(id string) func(*controlplanev1.ChalkosControlPlane) bool {
	return func(cp *controlplanev1.ChalkosControlPlane) bool {
		return slices.ContainsFunc(cp.Status.Rotations, func(o controlplanev1.RotationOutcome) bool { return o.ID == id })
	}
}

// trustsAlone checks that the node of the Machine trusts the CA of the PEM certificate alone under
// the name, as its chalkd status reports it, which the test reads with an admin certificate of the
// cluster's secrets.
func (l *lab) trustsAlone(ctx context.Context, machine, name, certificate string) error {
	sec, err := l.secrets(ctx)
	if err != nil {
		return err
	}
	addr, err := l.chalkdAddr(ctx, machine)
	if err != nil {
		return err
	}
	cert, err := sdk.AdminCertificate(sec, node.ClientName, time.Now())
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	conn, _, err := sdk.DialInstalled(ctx, addr, sec, machine, cert)
	if err != nil {
		return err
	}
	defer conn.Close()
	st, err := conn.Status(ctx, &nodev1.StatusRequest{})
	if err != nil {
		return err
	}
	fp, err := rotation.FingerprintOf(certificate)
	if err != nil {
		return err
	}
	return rotation.Trusts(st, name, []string{fp}, "")
}

// waitForTrustAlone waits until the node of the Machine trusts the CA of the PEM certificate alone
// under the name, as trustsAlone checks it.
func (l *lab) waitForTrustAlone(ctx context.Context, machine, name, certificate string) {
	l.t.Helper()
	l.waitFor(ctx, "the node "+machine+" to trust the new "+name+" alone", 5*time.Minute, func(ctx context.Context) (bool, string, error) {
		if err := l.trustsAlone(ctx, machine, name, certificate); err != nil {
			return false, err.Error(), nil
		}
		return true, "", nil
	})
}

// rotateKubernetesCAs rotates the Kubernetes CAs with proceed accept, raises the workers to two at
// the pause after the accept phase and waits for the new worker to be Ready, then raises proceed
// to finish. Once the rotation finished, the secrets hold new CAs alone, the three nodes are Ready
// through the kubeconfig Secret, which trusts the new Kubernetes CA alone, and the worker that
// joined during the rotation trusts it alone too.
func (l *lab) rotateKubernetesCAs(ctx context.Context) {
	l.t.Helper()
	const id = "e2e-kubernetes-ca"
	before, err := l.secrets(ctx)
	if err != nil {
		l.t.Fatal(err)
	}
	workers, err := l.machinesOf(ctx, false)
	if err != nil {
		l.t.Fatal(err)
	}
	start := time.Now()
	l.rotate(ctx, id, controlplanev1.RotateKubernetesCA, controlplanev1.ProceedAccept)
	paused := l.waitForRotation(ctx, "the rotation of the Kubernetes CAs to pause after its accept phase", 30*time.Minute, func(cp *controlplanev1.ChalkosControlPlane) bool {
		c := meta.FindStatusCondition(cp.Status.Conditions, controlplanev1.RotatingCondition)
		return c != nil && c.Reason == controlplanev1.RotationWaitingForProceedReason || rotated(id)(cp)
	})
	if r := paused.Status.Rotation; r == nil || r.ID != id || r.Phase != controlplanev1.RotationPhaseAccept {
		l.t.Fatalf("status.rotation at the pause: %+v", r)
	}
	// The worker joins at the pause, with the trust of the accept phase, and the rest of the
	// rotation brings it along.
	l.scaleWorkers(ctx, 2)
	l.waitForMachinesReady(ctx, 3, 30*time.Minute)
	l.rotate(ctx, id, controlplanev1.RotateKubernetesCA, controlplanev1.ProceedFinish)
	l.waitForRotation(ctx, "the rotation of the Kubernetes CAs to finish", 45*time.Minute, rotated(id))
	l.t.Logf("rotated the Kubernetes CAs in %s", since(start))
	// The workload client reaches the cluster with the kubeconfig Secret, which the API server
	// accepts only once it is issued from the new Kubernetes CA.
	machines := l.waitForMachinesReady(ctx, 3, 15*time.Minute)

	after, err := l.secrets(ctx)
	if err != nil {
		l.t.Fatal(err)
	}
	if after.Rotation != nil || after.Kubernetes.CA.Certificate == before.Kubernetes.CA.Certificate || len(after.Kubernetes.Accepted.CA) != 0 {
		l.t.Fatalf("after the rotation the secrets record the rotation %v, a new Kubernetes CA %v and %d accepted ones",
			after.Rotation, after.Kubernetes.CA.Certificate != before.Kubernetes.CA.Certificate, len(after.Kubernetes.Accepted.CA))
	}
	var kc corev1.Secret
	if err := l.c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: clusterName + "-kubeconfig"}, &kc); err != nil {
		l.t.Fatal(err)
	}
	cfg, err := clientcmd.Load(kc.Data["value"])
	if err != nil {
		l.t.Fatal(err)
	}
	for name, c := range cfg.Clusters {
		if string(c.CertificateAuthorityData) != after.Kubernetes.CABundle() {
			l.t.Errorf("the kubeconfig's cluster %s trusts other CAs than the new Kubernetes CA alone", name)
		}
	}
	// The control plane is read again: the kubeconfig is issued again in the pass that finishes.
	cp := &controlplanev1.ChalkosControlPlane{}
	if err := l.c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: clusterName}, cp); err != nil {
		l.t.Fatal(err)
	}
	l.checkKubeconfigCert(cp)

	var joined []string
	for _, m := range machines {
		if !util.IsControlPlaneMachine(&m) && !slices.ContainsFunc(workers, func(w clusterv1.Machine) bool { return w.Name == m.Name }) {
			joined = append(joined, m.Name)
		}
	}
	if len(joined) != 1 {
		l.t.Fatalf("workers that joined during the rotation: %v, want one", joined)
	}
	l.waitForTrustAlone(ctx, joined[0], kpki.NameKubernetesCA, after.Kubernetes.CA.Certificate)
}
