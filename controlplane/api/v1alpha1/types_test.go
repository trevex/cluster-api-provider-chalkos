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

package v1alpha1

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	autoscalingv1 "k8s.io/api/autoscaling/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	bootstrapv1 "github.com/trevex/cluster-api-provider-chalkos/bootstrap/api/v1alpha1"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
)

// testEnv and testClient are shared across this package's tests: envtest starts one apiserver
// with this package's CRDs installed, and every test talks to it through the same client.
var (
	testEnv    *envtest.Environment
	testClient client.Client
)

func TestMain(m *testing.M) {
	testEnv = &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
	}

	cfg, err := testEnv.Start()
	if err != nil {
		fmt.Fprintln(os.Stderr, "starting envtest:", err)
		os.Exit(1)
	}

	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		fmt.Fprintln(os.Stderr, "adding corev1 to scheme:", err)
		os.Exit(1)
	}
	if err := AddToScheme(scheme); err != nil {
		fmt.Fprintln(os.Stderr, "adding controlplane v1alpha1 to scheme:", err)
		os.Exit(1)
	}

	testClient, err = client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		fmt.Fprintln(os.Stderr, "creating client:", err)
		os.Exit(1)
	}

	// The apiserver bootstraps the "default" namespace itself; ignore it already being there.
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}
	if err := testClient.Create(context.Background(), ns); err != nil && !apierrors.IsAlreadyExists(err) {
		fmt.Fprintln(os.Stderr, "creating default namespace:", err)
		os.Exit(1)
	}

	code := m.Run()

	if err := testEnv.Stop(); err != nil {
		fmt.Fprintln(os.Stderr, "stopping envtest:", err)
	}
	os.Exit(code)
}

// digestImage returns a well-formed repository@sha256:… reference, filled with the given byte
// so different tests don't collide on a shared image.
func digestImage(fill byte) bootstrapv1.ImageReference {
	return bootstrapv1.ImageReference("example.com/chalkos@sha256:" + strings.Repeat(string(fill), 64))
}

// validMachineTemplate returns a ChalkosControlPlaneMachineTemplate referencing a plausible
// infrastructure template, valid under the ContractVersionedObjectReference's own pattern rules.
func validMachineTemplate() ChalkosControlPlaneMachineTemplate {
	return ChalkosControlPlaneMachineTemplate{
		Spec: ChalkosControlPlaneMachineTemplateSpec{
			InfrastructureRef: clusterv1.ContractVersionedObjectReference{
				APIGroup: "infrastructure.cluster.x-k8s.io",
				Kind:     "DockerMachineTemplate",
				Name:     "test-control-plane",
			},
		},
	}
}

func TestChalkosControlPlane_ReplicasOdd(t *testing.T) {
	ctx := t.Context()

	cases := []struct {
		name     string
		replicas *int32
		wantErr  bool
	}{
		{name: "one", replicas: ptr.To(int32(1)), wantErr: false},
		{name: "three", replicas: ptr.To(int32(3)), wantErr: false},
		{name: "unset defaults to one", replicas: nil, wantErr: false},
		{name: "two", replicas: ptr.To(int32(2)), wantErr: true},
		{name: "zero", replicas: ptr.To(int32(0)), wantErr: true},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cp := &ChalkosControlPlane{
				ObjectMeta: metav1.ObjectMeta{GenerateName: "replicas-", Namespace: "default"},
				Spec: ChalkosControlPlaneSpec{
					Replicas:        c.replicas,
					Version:         "v1.33.0",
					Image:           digestImage('a'),
					MachineTemplate: validMachineTemplate(),
				},
			}

			err := testClient.Create(ctx, cp)
			if c.wantErr {
				if err == nil {
					t.Fatalf("Create with replicas %v: want an error, got none", c.replicas)
				}
				if !apierrors.IsInvalid(err) {
					t.Fatalf("Create with replicas %v: got %v, want an Invalid error", c.replicas, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Create with replicas %v: %v", c.replicas, err)
			}
		})
	}
}

func TestChalkosControlPlane_ImagePattern(t *testing.T) {
	ctx := t.Context()

	cases := []struct {
		name    string
		image   bootstrapv1.ImageReference
		wantErr bool
	}{
		{name: "by digest", image: digestImage('b'), wantErr: false},
		{name: "by tag", image: "example.com/chalkos:latest", wantErr: true},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cp := &ChalkosControlPlane{
				ObjectMeta: metav1.ObjectMeta{GenerateName: "image-", Namespace: "default"},
				Spec: ChalkosControlPlaneSpec{
					Version:         "v1.33.0",
					Image:           c.image,
					MachineTemplate: validMachineTemplate(),
				},
			}

			err := testClient.Create(ctx, cp)
			if c.wantErr {
				if err == nil {
					t.Fatalf("Create with image %q: want an error, got none", c.image)
				}
				if !apierrors.IsInvalid(err) {
					t.Fatalf("Create with image %q: got %v, want an Invalid error", c.image, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Create with image %q: %v", c.image, err)
			}
		})
	}
}

// TestChalkosControlPlane_SpecRequired checks that a ChalkosControlPlane with no spec at all is
// refused: an optional spec would let Version's and Image's own validation go unevaluated, since
// a required field inside an absent object is not checked.
func TestChalkosControlPlane_SpecRequired(t *testing.T) {
	ctx := t.Context()

	cp := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"generateName": "nospec-", "namespace": "default"},
	}}
	cp.SetGroupVersionKind(GroupVersion.WithKind("ChalkosControlPlane"))

	err := testClient.Create(ctx, cp)
	if err == nil {
		t.Fatal("Create with no spec: want an error, got none")
	}
	if !apierrors.IsInvalid(err) {
		t.Fatalf("Create with no spec: got %v, want an Invalid error", err)
	}
}

// TestChalkosControlPlane_FilesMustBeAList checks that Files, whose schema has to stay
// permissive enough to carry any chalkos document, is still constrained to a list of objects: a
// bare string or object is refused rather than silently accepted.
func TestChalkosControlPlane_FilesMustBeAList(t *testing.T) {
	ctx := t.Context()

	cp := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"generateName": "files-notlist-", "namespace": "default"},
		"spec": map[string]any{
			"version": "v1.33.0",
			"image":   string(digestImage('e')),
			"machineTemplate": map[string]any{
				"spec": map[string]any{
					"infrastructureRef": map[string]any{
						"apiGroup": "infrastructure.cluster.x-k8s.io",
						"kind":     "DockerMachineTemplate",
						"name":     "test-control-plane",
					},
				},
			},
			"files": "not-a-list",
		},
	}}
	cp.SetGroupVersionKind(GroupVersion.WithKind("ChalkosControlPlane"))

	err := testClient.Create(ctx, cp)
	if err == nil {
		t.Fatal("Create with non-list files: want an error, got none")
	}
	if !apierrors.IsInvalid(err) {
		t.Fatalf("Create with non-list files: got %v, want an Invalid error", err)
	}
}

// TestChalkosControlPlane_KubeconfigDefault checks that omitting Kubeconfig entirely still
// defaults TTLSeconds: the parent field needs its own default for the nested one to apply.
func TestChalkosControlPlane_KubeconfigDefault(t *testing.T) {
	ctx := t.Context()

	cp := &ChalkosControlPlane{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "kubeconfig-", Namespace: "default"},
		Spec: ChalkosControlPlaneSpec{
			Version:         "v1.33.0",
			Image:           digestImage('f'),
			MachineTemplate: validMachineTemplate(),
		},
	}
	if err := testClient.Create(ctx, cp); err != nil {
		t.Fatalf("Create: %v", err)
	}

	got := &ChalkosControlPlane{}
	if err := testClient.Get(ctx, client.ObjectKeyFromObject(cp), got); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Spec.Kubeconfig.TTLSeconds == nil || *got.Spec.Kubeconfig.TTLSeconds != 86400 {
		t.Fatalf("Kubeconfig.TTLSeconds: got %v, want 86400", got.Spec.Kubeconfig.TTLSeconds)
	}
}

// TestChalkosControlPlaneTemplate_ImageOptional checks that the instantiated ChalkosControlPlane's
// Image can be left unset in a ClusterClass's template: its topology may compute it instead.
func TestChalkosControlPlaneTemplate_ImageOptional(t *testing.T) {
	ctx := t.Context()

	tmpl := &ChalkosControlPlaneTemplate{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "cptmpl-", Namespace: "default"},
		Spec: ChalkosControlPlaneTemplateSpec{
			Template: ChalkosControlPlaneTemplateResource{
				Spec: ChalkosControlPlaneTemplateResourceSpec{
					MachineTemplate: ChalkosControlPlaneTemplateMachineTemplate{
						ObjectMeta: clusterv1.ObjectMeta{Labels: map[string]string{"pool": "control-plane"}},
					},
				},
			},
		},
	}

	if err := testClient.Create(ctx, tmpl); err != nil {
		t.Fatalf("Create without image: %v", err)
	}

	got := &ChalkosControlPlaneTemplate{}
	if err := testClient.Get(ctx, client.ObjectKeyFromObject(tmpl), got); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Spec.Template.Spec.Image != "" {
		t.Fatalf("Image: got %q, want empty", got.Spec.Template.Spec.Image)
	}
}

// TestChalkosControlPlaneTemplate_NoInfrastructureRef checks that the template accepts a
// MachineTemplate without an infrastructure reference: a ClusterClass's topology computes that
// reference for each Cluster that uses it, so the template's type has no field for it at all.
func TestChalkosControlPlaneTemplate_NoInfrastructureRef(t *testing.T) {
	ctx := t.Context()

	tmpl := &ChalkosControlPlaneTemplate{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "cptmpl-noinfra-", Namespace: "default"},
		Spec: ChalkosControlPlaneTemplateSpec{
			Template: ChalkosControlPlaneTemplateResource{
				Spec: ChalkosControlPlaneTemplateResourceSpec{
					Image: digestImage('d'),
					MachineTemplate: ChalkosControlPlaneTemplateMachineTemplate{
						Spec: ChalkosControlPlaneTemplateMachineTemplateSpec{
							Deletion: ChalkosControlPlaneMachineTemplateDeletionSpec{
								NodeDrainTimeoutSeconds: ptr.To(int32(120)),
							},
						},
					},
				},
			},
		},
	}

	if err := testClient.Create(ctx, tmpl); err != nil {
		t.Fatalf("Create without infrastructureRef: %v", err)
	}
}

func TestChalkosControlPlane_Scale(t *testing.T) {
	ctx := t.Context()

	cp := &ChalkosControlPlane{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "scale-", Namespace: "default"},
		Spec: ChalkosControlPlaneSpec{
			Replicas:        ptr.To(int32(3)),
			Version:         "v1.33.0",
			Image:           digestImage('c'),
			MachineTemplate: validMachineTemplate(),
		},
	}
	if err := testClient.Create(ctx, cp); err != nil {
		t.Fatalf("Create: %v", err)
	}

	scale := &autoscalingv1.Scale{}
	if err := testClient.SubResource("scale").Get(ctx, cp, scale); err != nil {
		t.Fatalf("Get scale: %v", err)
	}
	if scale.Spec.Replicas != 3 {
		t.Fatalf("scale.Spec.Replicas: got %d, want 3", scale.Spec.Replicas)
	}

	scale.Spec.Replicas = 5
	if err := testClient.SubResource("scale").Update(ctx, cp, client.WithSubResourceBody(scale)); err != nil {
		t.Fatalf("Update scale: %v", err)
	}

	got := &ChalkosControlPlane{}
	if err := testClient.Get(ctx, client.ObjectKeyFromObject(cp), got); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Spec.Replicas == nil || *got.Spec.Replicas != 5 {
		t.Fatalf("Spec.Replicas after scale: got %v, want 5", got.Spec.Replicas)
	}
}

// TestChalkosControlPlane_ScaleEvenRefused checks that the odd-replicas rule still applies when
// scaling through the scale subresource, not just on a direct update of spec.replicas.
func TestChalkosControlPlane_ScaleEvenRefused(t *testing.T) {
	ctx := t.Context()

	cp := &ChalkosControlPlane{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "scale-even-", Namespace: "default"},
		Spec: ChalkosControlPlaneSpec{
			Replicas:        ptr.To(int32(3)),
			Version:         "v1.33.0",
			Image:           digestImage('0'),
			MachineTemplate: validMachineTemplate(),
		},
	}
	if err := testClient.Create(ctx, cp); err != nil {
		t.Fatalf("Create: %v", err)
	}

	scale := &autoscalingv1.Scale{}
	if err := testClient.SubResource("scale").Get(ctx, cp, scale); err != nil {
		t.Fatalf("Get scale: %v", err)
	}

	scale.Spec.Replicas = 4
	err := testClient.SubResource("scale").Update(ctx, cp, client.WithSubResourceBody(scale))
	if err == nil {
		t.Fatal("Update scale to 4: want an error, got none")
	}
	if !apierrors.IsInvalid(err) {
		t.Fatalf("Update scale to 4: got %v, want an Invalid error", err)
	}

	got := &ChalkosControlPlane{}
	if err := testClient.Get(ctx, client.ObjectKeyFromObject(cp), got); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Spec.Replicas == nil || *got.Spec.Replicas != 3 {
		t.Fatalf("Spec.Replicas after refused scale: got %v, want unchanged at 3", got.Spec.Replicas)
	}
}

// rolloutWithSurge is a rollout of the maxSurge given, nil for the default.
func rolloutWithSurge(maxSurge *int32) ChalkosControlPlaneRolloutSpec {
	return ChalkosControlPlaneRolloutSpec{Strategy: ChalkosControlPlaneRolloutStrategy{RollingUpdate: ChalkosControlPlaneRollingUpdate{MaxSurge: maxSurge}}}
}

// maxSurge is 1, its default, or 0, and 0 needs at least three replicas: with fewer, removing a
// control plane first loses etcd's quorum.
func TestChalkosControlPlane_MaxSurge(t *testing.T) {
	ctx := t.Context()
	for _, c := range []struct {
		name               string
		replicas, maxSurge *int32
		wantErr            bool
	}{
		{name: "the default, one replica", replicas: ptr.To[int32](1)},
		{name: "one, one replica", replicas: ptr.To[int32](1), maxSurge: ptr.To[int32](1)},
		{name: "zero, three replicas", replicas: ptr.To[int32](3), maxSurge: ptr.To[int32](0)},
		{name: "zero, one replica", replicas: ptr.To[int32](1), maxSurge: ptr.To[int32](0), wantErr: true},
		{name: "zero, replicas left to their default", maxSurge: ptr.To[int32](0), wantErr: true},
		{name: "two", replicas: ptr.To[int32](3), maxSurge: ptr.To[int32](2), wantErr: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := &ChalkosControlPlane{
				ObjectMeta: metav1.ObjectMeta{GenerateName: "surge-", Namespace: "default"},
				Spec: ChalkosControlPlaneSpec{
					Replicas: c.replicas, Version: "v1.33.0", Image: digestImage('1'),
					MachineTemplate: validMachineTemplate(), Rollout: rolloutWithSurge(c.maxSurge),
				},
			}
			switch err := testClient.Create(ctx, cp); {
			case c.wantErr && (!apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "maxSurge")):
				t.Fatalf("Create: %v, want an Invalid error on maxSurge", err)
			case !c.wantErr && err != nil:
				t.Fatalf("Create: %v", err)
			}
		})
	}
}

// A control plane that removes Machines first is not scaled below three replicas.
func TestChalkosControlPlane_ScaleBelowThreeWithoutSurgeRefused(t *testing.T) {
	ctx := t.Context()
	cp := &ChalkosControlPlane{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "surge-", Namespace: "default"},
		Spec: ChalkosControlPlaneSpec{
			Replicas: ptr.To[int32](3), Version: "v1.33.0", Image: digestImage('2'),
			MachineTemplate: validMachineTemplate(), Rollout: rolloutWithSurge(ptr.To[int32](0)),
		},
	}
	if err := testClient.Create(ctx, cp); err != nil {
		t.Fatal(err)
	}
	cp.Spec.Replicas = ptr.To[int32](1)
	if err := testClient.Update(ctx, cp); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "maxSurge") {
		t.Fatalf("Update to one replica: %v, want an Invalid error on maxSurge", err)
	}
}

// The scale subresource cannot scale a control plane that removes Machines first below three
// replicas either.
func TestChalkosControlPlane_ScaleSubresourceBelowThreeWithoutSurgeRefused(t *testing.T) {
	ctx := t.Context()
	cp := &ChalkosControlPlane{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "surge-scale-", Namespace: "default"},
		Spec: ChalkosControlPlaneSpec{
			Replicas: ptr.To[int32](3), Version: "v1.33.0", Image: digestImage('4'),
			MachineTemplate: validMachineTemplate(), Rollout: rolloutWithSurge(ptr.To[int32](0)),
		},
	}
	if err := testClient.Create(ctx, cp); err != nil {
		t.Fatal(err)
	}
	scale := &autoscalingv1.Scale{}
	if err := testClient.SubResource("scale").Get(ctx, cp, scale); err != nil {
		t.Fatalf("Get scale: %v", err)
	}
	scale.Spec.Replicas = 1
	if err := testClient.SubResource("scale").Update(ctx, cp, client.WithSubResourceBody(scale)); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "maxSurge") {
		t.Fatalf("Update scale to 1: %v, want an Invalid error on maxSurge", err)
	}
	got := &ChalkosControlPlane{}
	if err := testClient.Get(ctx, client.ObjectKeyFromObject(cp), got); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Spec.Replicas == nil || *got.Spec.Replicas != 3 {
		t.Fatalf("Spec.Replicas after refused scale: got %v, want unchanged at 3", got.Spec.Replicas)
	}
}

// A template, which has no replicas, accepts a maxSurge of 0; the control plane made from it is
// checked against its own replicas.
func TestChalkosControlPlaneTemplate_MaxSurgeZero(t *testing.T) {
	tmpl := &ChalkosControlPlaneTemplate{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "cptmpl-surge-", Namespace: "default"},
		Spec: ChalkosControlPlaneTemplateSpec{
			Template: ChalkosControlPlaneTemplateResource{
				Spec: ChalkosControlPlaneTemplateResourceSpec{
					Image:   digestImage('5'),
					Rollout: rolloutWithSurge(ptr.To[int32](0)),
				},
			},
		},
	}
	if err := testClient.Create(t.Context(), tmpl); err != nil {
		t.Fatalf("Create with maxSurge 0: %v", err)
	}
}

// rollout.after is kept as written, and observedFiles round-trips through the status
// subresource.
func TestChalkosControlPlane_RolloutAfterAndObservedFiles(t *testing.T) {
	ctx := t.Context()
	after := metav1.Date(2026, 11, 28, 9, 0, 0, 0, time.UTC)
	cp := &ChalkosControlPlane{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "after-", Namespace: "default"},
		Spec: ChalkosControlPlaneSpec{
			Version: "v1.33.0", Image: digestImage('3'), MachineTemplate: validMachineTemplate(),
			Rollout: ChalkosControlPlaneRolloutSpec{After: after},
		},
	}
	if err := testClient.Create(ctx, cp); err != nil {
		t.Fatal(err)
	}
	const observed = "{\"apiVersion\":\"kubernetes.chalkos.dev/v1alpha1\",\"kind\":\"Cluster\"}\n"
	cp.Status.ObservedFiles = observed
	if err := testClient.Status().Update(ctx, cp); err != nil {
		t.Fatalf("Update status: %v", err)
	}
	got := &ChalkosControlPlane{}
	if err := testClient.Get(ctx, client.ObjectKeyFromObject(cp), got); err != nil {
		t.Fatal(err)
	}
	if !got.Spec.Rollout.After.Equal(&after) {
		t.Errorf("rollout.after: got %v, want %v", got.Spec.Rollout.After, after)
	}
	if got.Status.ObservedFiles != observed {
		t.Errorf("observedFiles: got %q, want %q", got.Status.ObservedFiles, observed)
	}
}

// spec.remediation takes KCP's limits, refuses negative periods, and may be left out.
func TestChalkosControlPlane_Remediation(t *testing.T) {
	ctx := t.Context()
	for _, c := range []struct {
		name    string
		spec    ChalkosControlPlaneRemediationSpec
		wantErr bool
	}{
		{"limits", ChalkosControlPlaneRemediationSpec{MaxRetry: ptr.To[int32](3), RetryPeriodSeconds: ptr.To[int32](600), MinHealthyPeriodSeconds: ptr.To[int32](7200)}, false},
		{"none", ChalkosControlPlaneRemediationSpec{}, false},
		{"negative retry period", ChalkosControlPlaneRemediationSpec{RetryPeriodSeconds: ptr.To[int32](-1)}, true},
		{"negative healthy period", ChalkosControlPlaneRemediationSpec{MinHealthyPeriodSeconds: ptr.To[int32](-1)}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := &ChalkosControlPlane{
				ObjectMeta: metav1.ObjectMeta{GenerateName: "remediation-", Namespace: "default"},
				Spec: ChalkosControlPlaneSpec{
					Version: "v1.33.0", Image: digestImage('e'), MachineTemplate: validMachineTemplate(), Remediation: c.spec,
				},
			}
			err := testClient.Create(ctx, cp)
			if (err != nil) != c.wantErr {
				t.Fatalf("create: %v, want an error: %v", err, c.wantErr)
			}
			if err != nil {
				return
			}
			got := &ChalkosControlPlane{}
			if err := testClient.Get(ctx, client.ObjectKeyFromObject(cp), got); err != nil {
				t.Fatal(err)
			}
			r := got.Spec.Remediation
			if ptr.Deref(r.MaxRetry, -1) != ptr.Deref(c.spec.MaxRetry, -1) || ptr.Deref(r.RetryPeriodSeconds, -1) != ptr.Deref(c.spec.RetryPeriodSeconds, -1) ||
				ptr.Deref(r.MinHealthyPeriodSeconds, -1) != ptr.Deref(c.spec.MinHealthyPeriodSeconds, -1) {
				t.Errorf("remediation %+v, want %+v", r, c.spec)
			}
		})
	}
}

// status.lastRemediation records a retry count of zero.
func TestChalkosControlPlane_LastRemediation(t *testing.T) {
	ctx := t.Context()
	cp := &ChalkosControlPlane{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "last-remediation-", Namespace: "default"},
		Spec:       ChalkosControlPlaneSpec{Version: "v1.33.0", Image: digestImage('f'), MachineTemplate: validMachineTemplate()},
	}
	if err := testClient.Create(ctx, cp); err != nil {
		t.Fatal(err)
	}
	cp.Status.LastRemediation = LastRemediationStatus{Machine: "cp-abcde", Time: metav1.NewTime(time.Now().Truncate(time.Second)), RetryCount: ptr.To[int32](0)}
	if err := testClient.Status().Update(ctx, cp); err != nil {
		t.Fatal(err)
	}
	got := &ChalkosControlPlane{}
	if err := testClient.Get(ctx, client.ObjectKeyFromObject(cp), got); err != nil {
		t.Fatal(err)
	}
	if l := got.Status.LastRemediation; l.Machine != "cp-abcde" || l.RetryCount == nil || *l.RetryCount != 0 || l.Time.IsZero() {
		t.Errorf("lastRemediation %+v", l)
	}
}

// A ClusterClass's template carries spec.remediation.
func TestChalkosControlPlaneTemplate_Remediation(t *testing.T) {
	ctx := t.Context()
	tpl := &ChalkosControlPlaneTemplate{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "remediation-", Namespace: "default"},
		Spec: ChalkosControlPlaneTemplateSpec{Template: ChalkosControlPlaneTemplateResource{
			Spec: ChalkosControlPlaneTemplateResourceSpec{Remediation: ChalkosControlPlaneRemediationSpec{MaxRetry: ptr.To[int32](2)}},
		}},
	}
	if err := testClient.Create(ctx, tpl); err != nil {
		t.Fatal(err)
	}
	got := &ChalkosControlPlaneTemplate{}
	if err := testClient.Get(ctx, client.ObjectKeyFromObject(tpl), got); err != nil {
		t.Fatal(err)
	}
	if ptr.Deref(got.Spec.Template.Spec.Remediation.MaxRetry, 0) != 2 {
		t.Errorf("template remediation %+v", got.Spec.Template.Spec.Remediation)
	}
}

// rotationsCP is a valid ChalkosControlPlane with the rotations.
func rotationsCP(fill byte, rs ...ChalkosControlPlaneRotation) *ChalkosControlPlane {
	return &ChalkosControlPlane{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "rotations-", Namespace: "default"},
		Spec:       ChalkosControlPlaneSpec{Version: "v1.33.0", Image: digestImage(fill), MachineTemplate: validMachineTemplate(), Rotations: rs},
	}
}

// An entry of spec.rotations defaults proceed to accept; its id must be a DNS label that is not
// the policy's, and the list holds at most 16 entries.
func TestChalkosControlPlane_RotationsCreate(t *testing.T) {
	ctx := t.Context()
	many := make([]ChalkosControlPlaneRotation, 17)
	for i := range many {
		many[i] = ChalkosControlPlaneRotation{ID: fmt.Sprintf("r%d", i), Kind: RotateOSCA}
	}
	for _, c := range []struct {
		name    string
		rs      []ChalkosControlPlaneRotation
		wantErr string
	}{
		{"one", []ChalkosControlPlaneRotation{{ID: "ca-2026", Kind: RotateKubernetesCA}}, ""},
		{"policy id", []ChalkosControlPlaneRotation{{ID: "auto-os-ca-20261129", Kind: RotateOSCA}}, "rotation policy's"},
		{"not a label", []ChalkosControlPlaneRotation{{ID: "CA_2026", Kind: RotateOSCA}}, "spec.rotations[0].id"},
		{"unknown kind", []ChalkosControlPlaneRotation{{ID: "x", Kind: "tls"}}, "spec.rotations[0].kind"},
		{"unknown proceed", []ChalkosControlPlaneRotation{{ID: "x", Kind: RotateOSCA, Proceed: "refresh"}}, "spec.rotations[0].proceed"},
		{"duplicate id", []ChalkosControlPlaneRotation{{ID: "x", Kind: RotateOSCA}, {ID: "x", Kind: RotateNodeCA}}, "Duplicate value"},
		{"seventeen", many, "must have at most 16 items"},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := rotationsCP('1', c.rs...)
			err := testClient.Create(ctx, cp)
			if c.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), c.wantErr) {
					t.Fatalf("create: %v, want an error naming %q", err, c.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			got := &ChalkosControlPlane{}
			if err := testClient.Get(ctx, client.ObjectKeyFromObject(cp), got); err != nil {
				t.Fatal(err)
			}
			if p := got.Spec.Rotations[0].Proceed; p != ProceedAccept {
				t.Errorf("proceed %q, want the default accept", p)
			}
		})
	}
}

// An entry keeps its kind, and its proceed only goes forward; entries may be added and removed.
func TestChalkosControlPlane_RotationsUpdate(t *testing.T) {
	ctx := t.Context()
	for _, c := range []struct {
		name    string
		change  func(*[]ChalkosControlPlaneRotation)
		wantErr string
	}{
		{"raise proceed", func(rs *[]ChalkosControlPlaneRotation) { (*rs)[0].Proceed = ProceedFinish }, ""},
		{"keep proceed", func(rs *[]ChalkosControlPlaneRotation) { (*rs)[0].Proceed = ProceedSwitch }, ""},
		{"lower proceed", func(rs *[]ChalkosControlPlaneRotation) { (*rs)[0].Proceed = ProceedAccept }, "cannot go back"},
		{"unset proceed", func(rs *[]ChalkosControlPlaneRotation) { (*rs)[0].Proceed = "" }, "cannot go back"},
		{"change kind", func(rs *[]ChalkosControlPlaneRotation) { (*rs)[0].Kind = RotateOSCA }, "kind cannot change"},
		{"add one", func(rs *[]ChalkosControlPlaneRotation) {
			*rs = append(*rs, ChalkosControlPlaneRotation{ID: "next", Kind: RotateOSCA})
		}, ""},
		{"remove it", func(rs *[]ChalkosControlPlaneRotation) { *rs = nil }, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := rotationsCP('2', ChalkosControlPlaneRotation{ID: "ca-2026", Kind: RotateKubernetesCA, Proceed: ProceedSwitch})
			if err := testClient.Create(ctx, cp); err != nil {
				t.Fatal(err)
			}
			c.change(&cp.Spec.Rotations)
			err := testClient.Update(ctx, cp)
			if c.wantErr == "" && err != nil || c.wantErr != "" && (err == nil || !strings.Contains(err.Error(), c.wantErr)) {
				t.Fatalf("update: %v, want an error naming %q", err, c.wantErr)
			}
		})
	}
}

// spec.rotationPolicy.rotateBeforeSeconds lies between a day and three years.
func TestChalkosControlPlane_RotationPolicy(t *testing.T) {
	ctx := t.Context()
	for _, c := range []struct {
		name    string
		seconds int32
		wantErr bool
	}{
		{"a day", 24 * 3600, false},
		{"a year", 365 * 24 * 3600, false},
		{"three years", 3 * 365 * 24 * 3600, false},
		{"an hour", 3600, true},
		{"four years", 4 * 365 * 24 * 3600, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := rotationsCP('3')
			cp.Spec.RotationPolicy.RotateBeforeSeconds = ptr.To(c.seconds)
			if err := testClient.Create(ctx, cp); (err != nil) != c.wantErr {
				t.Fatalf("create: %v, want an error: %v", err, c.wantErr)
			}
		})
	}
}

// The status records the running rotation, the finished ones and the CAs' expiry.
func TestChalkosControlPlane_RotationStatus(t *testing.T) {
	ctx := t.Context()
	cp := rotationsCP('4')
	if err := testClient.Create(ctx, cp); err != nil {
		t.Fatal(err)
	}
	at := metav1.NewTime(time.Now().Truncate(time.Second))
	cp.Status.Rotation = &ChalkosControlPlaneRotationStatus{
		ID: "ca-2026", Kind: RotateKubernetesCA, Phase: RotationPhaseAccept, Applied: ptr.To(true),
		WaitingFor: "paused", StartedAt: at, Source: RotationSourceSpec,
	}
	cp.Status.Rotations = []RotationOutcome{{ID: "auto-os-ca-20261129", Kind: RotateOSCA, Source: RotationSourcePolicy, FinishedAt: at}}
	cp.Status.Certificates = []CertificateStatus{{Name: "OS CA", NotAfter: at}}
	if err := testClient.Status().Update(ctx, cp); err != nil {
		t.Fatal(err)
	}
	got := &ChalkosControlPlane{}
	if err := testClient.Get(ctx, client.ObjectKeyFromObject(cp), got); err != nil {
		t.Fatal(err)
	}
	if r := got.Status.Rotation; r == nil || r.ID != "ca-2026" || !ptr.Deref(r.Applied, false) || !r.StartedAt.Equal(&at) {
		t.Errorf("rotation %+v", r)
	}
	if len(got.Status.Rotations) != 1 || len(got.Status.Certificates) != 1 {
		t.Errorf("rotations %+v, certificates %+v", got.Status.Rotations, got.Status.Certificates)
	}
}

// A ClusterClass's template carries spec.rotationPolicy; rotations are each cluster's own.
func TestChalkosControlPlaneTemplate_RotationPolicy(t *testing.T) {
	ctx := t.Context()
	tpl := &ChalkosControlPlaneTemplate{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "rotations-", Namespace: "default"},
		Spec: ChalkosControlPlaneTemplateSpec{Template: ChalkosControlPlaneTemplateResource{
			Spec: ChalkosControlPlaneTemplateResourceSpec{
				RotationPolicy: ChalkosControlPlaneRotationPolicy{RotateBeforeSeconds: ptr.To[int32](365 * 24 * 3600)},
			},
		}},
	}
	if err := testClient.Create(ctx, tpl); err != nil {
		t.Fatal(err)
	}
	got := &ChalkosControlPlaneTemplate{}
	if err := testClient.Get(ctx, client.ObjectKeyFromObject(tpl), got); err != nil {
		t.Fatal(err)
	}
	if ptr.Deref(got.Spec.Template.Spec.RotationPolicy.RotateBeforeSeconds, 0) != 365*24*3600 {
		t.Errorf("template policy %+v", got.Spec.Template.Spec.RotationPolicy)
	}
}
