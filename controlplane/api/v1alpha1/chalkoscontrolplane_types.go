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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"

	bootstrapv1 "github.com/trevex/cluster-api-provider-chalkos/bootstrap/api/v1alpha1"
)

// ChalkosControlPlaneFinalizer keeps a ChalkosControlPlane until its Machines are deleted: the
// Cluster API core controllers do not wait for a control plane's Machines when they delete a
// Cluster.
const ChalkosControlPlaneFinalizer = "controlplane.cluster.x-k8s.io/chalkoscontrolplane"

// SpecHashAnnotation holds, on each control-plane Machine and its ChalkosConfig, the SHA-256 of
// what the Machine was made from: the ChalkosControlPlane's version, image, files and
// infrastructure template. A Machine whose hash differs from the ChalkosControlPlane's is not up
// to date and is replaced.
const SpecHashAnnotation = "controlplane.cluster.x-k8s.io/chalkos-spec-hash"

// RemediationInProgressAnnotation is set on a ChalkosControlPlane between the deletion of an
// unhealthy Machine it remediates and the creation of the Machine that replaces it, as Cluster
// API's own control plane sets it. Its value is the remediation's JSON: {machine, timestamp,
// retryCount}. The replacement takes it over as RemediationForAnnotation.
const RemediationInProgressAnnotation = "controlplane.cluster.x-k8s.io/remediation-in-progress"

// RemediationForAnnotation is set on a control-plane Machine that replaces a remediated one, with
// RemediationInProgressAnnotation's value. When it turns unhealthy in turn, its remediation counts
// as a retry of the same sequence.
const RemediationForAnnotation = "controlplane.cluster.x-k8s.io/remediation-for"

// DefaultMinHealthyPeriodSeconds is minHealthyPeriodSeconds when spec.remediation names none: an
// hour, as with Cluster API's own control plane.
const DefaultMinHealthyPeriodSeconds = int32(60 * 60)

// ChalkosControlPlaneSpec is the chalkos part of a cluster's control plane: the image its
// Machines install, how many there are, and the documents of the cluster's node pool.
// +kubebuilder:validation:XValidation:rule="self.?rollout.?strategy.?rollingUpdate.?maxSurge.orValue(1) == 1 || self.?replicas.orValue(1) >= 3",message="rollout.strategy.rollingUpdate.maxSurge 0 needs at least 3 replicas: with fewer, removing a control plane first loses etcd's quorum"
type ChalkosControlPlaneSpec struct {
	// Replicas is the number of control planes to run. It must be odd, so the control plane's
	// etcd can form a quorum: an even count tolerates no more failures than the odd count below
	// it, while using one more Machine. It defaults to 1.
	// +optional
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:XValidation:rule="self % 2 == 1",message="replicas must be odd"
	Replicas *int32 `json:"replicas,omitempty"`

	// Version is the Kubernetes version the control planes run. The chalkos image they install
	// must carry a kubelet of this same release.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	// +kubebuilder:validation:XValidation:rule="self.startsWith('v')",message="version must start with v"
	Version string `json:"version,omitempty"`

	// Image is the chalkos image the control planes install, by digest: repository@sha256:….
	// +required
	Image bootstrapv1.ImageReference `json:"image"`

	// ImagePullSecretRef names a Secret of type kubernetes.io/dockerconfigjson in the
	// ChalkosControlPlane's namespace whose credentials the controller reads the image with. The
	// node pulls with the Registry documents among Files.
	// +optional
	ImagePullSecretRef *corev1.LocalObjectReference `json:"imagePullSecretRef,omitempty"`

	// MachineTemplate is what the control planes' Machines are made from.
	// +required
	MachineTemplate ChalkosControlPlaneMachineTemplate `json:"machineTemplate,omitempty,omitzero"`

	// Rollout says when the control planes' Machines are replaced and how. A Machine is replaced
	// when the version, image, files or infrastructure template it was made from changed, or it
	// was created before rollout.after.
	// +optional
	Rollout ChalkosControlPlaneRolloutSpec `json:"rollout,omitempty,omitzero"`

	// Remediation says how the control planes' Machines that a MachineHealthCheck marks unhealthy
	// are replaced.
	// +optional
	Remediation ChalkosControlPlaneRemediationSpec `json:"remediation,omitempty,omitzero"`

	// Rotations are rotations of the cluster's CAs and keys, run one at a time in list order: the
	// first entry whose id status.rotations does not record as finished runs next. A rotation
	// cannot be stopped once it began; removing its entry only keeps it at its next pause.
	// +optional
	// +listType=map
	// +listMapKey=id
	// +kubebuilder:validation:MaxItems=16
	Rotations []ChalkosControlPlaneRotation `json:"rotations,omitempty"`

	// RotationPolicy starts rotations of the CAs before they expire, while no entry of rotations
	// waits to run.
	// +optional
	RotationPolicy ChalkosControlPlaneRotationPolicy `json:"rotationPolicy,omitempty,omitzero"`

	// Files are the cluster-wide chalkos config documents every node of the cluster gets (such as
	// Flannel, Addon and Registry documents), together with the control planes' own Node fields.
	// They must hold the Cluster document, which names the etcd, coredns, pause and flannel images;
	// the controllers derive the API server's, controller-manager's, scheduler's and kube-proxy's
	// from the version where it names none. Fields the controllers own are refused: the Node's type
	// and providerID, the Cluster's endpoint, and its ipFamilies, podCIDRs and serviceCIDRs when the
	// Cluster's clusterNetwork gives ranges. The cluster-wide documents other than Secrets are also
	// recorded in status.observedFiles, so very large files count about twice against the
	// object's size limit.
	// +optional
	// +kubebuilder:pruning:PreserveUnknownFields
	// +kubebuilder:validation:MaxItems=256
	Files []runtime.RawExtension `json:"files,omitempty"`

	// Kubeconfig says how the cluster's kubeconfig Secret's certificate is issued.
	// +optional
	// +kubebuilder:default={}
	Kubeconfig KubeconfigSpec `json:"kubeconfig,omitempty,omitzero"`
}

// ChalkosControlPlaneMachineTemplate is what the control planes' Machines are made from.
type ChalkosControlPlaneMachineTemplate struct {
	// ObjectMeta is the metadata the control planes' Machines start with.
	// +optional
	ObjectMeta clusterv1.ObjectMeta `json:"metadata,omitempty,omitzero"`

	// Spec is the control planes' Machines' spec.
	// +required
	Spec ChalkosControlPlaneMachineTemplateSpec `json:"spec,omitempty,omitzero"`
}

// ChalkosControlPlaneMachineTemplateSpec is the control planes' Machines' spec.
type ChalkosControlPlaneMachineTemplateSpec struct {
	// InfrastructureRef is a required reference to the infrastructure resource backing each
	// control plane's Machine, offered by an infrastructure provider.
	// +required
	InfrastructureRef clusterv1.ContractVersionedObjectReference `json:"infrastructureRef,omitempty,omitzero"`

	// Deletion contains configuration options for a control plane's Machine's deletion.
	// +optional
	Deletion ChalkosControlPlaneMachineTemplateDeletionSpec `json:"deletion,omitempty,omitzero"`
}

// ChalkosControlPlaneMachineTemplateDeletionSpec contains configuration options for a control
// plane's Machine's deletion.
// +kubebuilder:validation:MinProperties=1
type ChalkosControlPlaneMachineTemplateDeletionSpec struct {
	// NodeDrainTimeoutSeconds is the total amount of time the controller spends draining a
	// control plane's node. Its default, 0, means the node is drained without a time limit.
	// +optional
	// +kubebuilder:validation:Minimum=0
	NodeDrainTimeoutSeconds *int32 `json:"nodeDrainTimeoutSeconds,omitempty"`

	// NodeVolumeDetachTimeoutSeconds is the total amount of time the controller waits for all of
	// a control plane's volumes to detach. Its default, 0, means it waits without a time limit.
	// +optional
	// +kubebuilder:validation:Minimum=0
	NodeVolumeDetachTimeoutSeconds *int32 `json:"nodeVolumeDetachTimeoutSeconds,omitempty"`

	// NodeDeletionTimeoutSeconds is how long the controller attempts to delete a control plane
	// Machine's Node, measured from when that deletion started. A value of 0 retries
	// indefinitely.
	// +optional
	// +kubebuilder:validation:Minimum=0
	NodeDeletionTimeoutSeconds *int32 `json:"nodeDeletionTimeoutSeconds,omitempty"`
}

// KubeconfigSpec says how a cluster's kubeconfig Secret's certificate is issued.
type KubeconfigSpec struct {
	// TTLSeconds is how long, in seconds, the kubeconfig Secret's client certificate is valid.
	// The certificate is issued again once two thirds of the TTL have passed.
	// +optional
	// +kubebuilder:default=86400
	// +kubebuilder:validation:Minimum=600
	TTLSeconds *int32 `json:"ttlSeconds,omitempty"`
}

// ChalkosControlPlaneRolloutSpec says when the control planes' Machines are replaced and how.
type ChalkosControlPlaneRolloutSpec struct {
	// After replaces every control-plane Machine created before it, once it has passed, even when
	// nothing else changed. Written in RFC 3339, such as 2026-11-28T09:00:00Z.
	// +optional
	After metav1.Time `json:"after,omitempty,omitzero"`

	// Strategy says how a Machine that is not up to date is replaced.
	// +optional
	Strategy ChalkosControlPlaneRolloutStrategy `json:"strategy,omitempty,omitzero"`
}

// ChalkosControlPlaneRolloutStrategy says how the control planes' Machines are replaced.
type ChalkosControlPlaneRolloutStrategy struct {
	// RollingUpdate replaces the Machines one at a time, the oldest first.
	// +optional
	RollingUpdate ChalkosControlPlaneRollingUpdate `json:"rollingUpdate,omitempty,omitzero"`
}

// ChalkosControlPlaneRollingUpdate replaces the control planes' Machines one at a time.
type ChalkosControlPlaneRollingUpdate struct {
	// MaxSurge is how many Machines above replicas the control plane runs while it replaces one.
	// 1, the default, creates the replacement first and deletes the old Machine once the new one
	// has joined etcd. 0 deletes the old Machine first and creates the replacement once it is
	// gone, which needs at least three replicas.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	MaxSurge *int32 `json:"maxSurge,omitempty"`
}

// ChalkosControlPlaneRemediationSpec limits how often the control plane replaces the Machines a
// MachineHealthCheck marks unhealthy, as Cluster API's own control plane does.
// +kubebuilder:validation:MinProperties=1
type ChalkosControlPlaneRemediationSpec struct {
	// MaxRetry is how many times a remediation is retried: a retry is the remediation of a Machine
	// that replaced a remediated one and turned unhealthy within minHealthyPeriodSeconds of that
	// remediation. Once reached, the Machine is not remediated until it turns unhealthy after
	// minHealthyPeriodSeconds. Unset, retries are not limited.
	// +optional
	MaxRetry *int32 `json:"maxRetry,omitempty"`

	// RetryPeriodSeconds is how long after a remediation a retry waits. Unset, a retry happens at
	// once.
	// +optional
	// +kubebuilder:validation:Minimum=0
	RetryPeriodSeconds *int32 `json:"retryPeriodSeconds,omitempty"`

	// MinHealthyPeriodSeconds is how long after a remediation a Machine that turns unhealthy counts
	// as a retry of it; after that it starts a new sequence, whose retries count from zero. Unset,
	// it is 3600, an hour.
	// +optional
	// +kubebuilder:validation:Minimum=0
	MinHealthyPeriodSeconds *int32 `json:"minHealthyPeriodSeconds,omitempty"`
}

// RotationKind names what a rotation replaces, as chalkctl rotate names it.
// +kubebuilder:validation:Enum=os-ca;node-ca;kubernetes-ca;service-account-key;encryption-key
type RotationKind string

// The kinds of rotation.
const (
	// RotateOSCA replaces the OS CA, which issues the admin certificates and the node CA, and with
	// it the node CA.
	RotateOSCA RotationKind = "os-ca"
	// RotateNodeCA replaces the node CA, which issues the nodes' certificates.
	RotateNodeCA RotationKind = "node-ca"
	// RotateKubernetesCA replaces the Kubernetes, front-proxy, etcd and kubelet serving CAs.
	RotateKubernetesCA RotationKind = "kubernetes-ca"
	// RotateServiceAccountKey replaces the key that signs service-account tokens.
	RotateServiceAccountKey RotationKind = "service-account-key"
	// RotateEncryptionKey replaces the key the API server encrypts Secrets in etcd with.
	RotateEncryptionKey RotationKind = "encryption-key"
)

// RotationProceed is how far a rotation may go past the pauses its kind asks for.
// +kubebuilder:validation:Enum=accept;switch;finish
type RotationProceed string

const (
	// ProceedAccept stops at the first pause: after the accept phase where the kind pauses there,
	// such as the OS CA's and the Kubernetes CAs', else after the refresh.
	ProceedAccept RotationProceed = "accept"
	// ProceedSwitch goes past the pause after the accept phase and stops after the refresh.
	ProceedSwitch RotationProceed = "switch"
	// ProceedFinish goes past every pause, to the end of the finish.
	ProceedFinish RotationProceed = "finish"
)

// RotationPhase is a phase of a rotation, in order: accept makes every node trust the new value
// besides the old one, switch issues or signs with the new value, refresh issues again what the
// old value issued, finish removes the old value.
// +kubebuilder:validation:Enum=accept;switch;refresh;finish
type RotationPhase string

const (
	RotationPhaseAccept  RotationPhase = "accept"
	RotationPhaseSwitch  RotationPhase = "switch"
	RotationPhaseRefresh RotationPhase = "refresh"
	RotationPhaseFinish  RotationPhase = "finish"
)

// RotationSource says what started a rotation.
// +kubebuilder:validation:Enum=spec;policy
type RotationSource string

const (
	// RotationSourceSpec is a rotation an entry of spec.rotations asks for.
	RotationSourceSpec RotationSource = "spec"
	// RotationSourcePolicy is a rotation spec.rotationPolicy started.
	RotationSourcePolicy RotationSource = "policy"
)

// PolicyRotationPrefix begins the id of every rotation the rotation policy starts:
// auto-<kind>-<date>, the date it started on in UTC as YYYYMMDD. An entry of spec.rotations may
// not use it.
const PolicyRotationPrefix = "auto-"

// ChalkosControlPlaneRotation is a rotation of the cluster's CAs or keys that the user asks for.
// +kubebuilder:validation:XValidation:rule="self.kind == oldSelf.kind",message="a rotation's kind cannot change; give a rotation of another kind its own id"
// +kubebuilder:validation:XValidation:rule="{'accept': 0, 'switch': 1, 'finish': 2}[self.?proceed.orValue('accept')] >= {'accept': 0, 'switch': 1, 'finish': 2}[oldSelf.?proceed.orValue('accept')]",message="a rotation's proceed cannot go back: the pauses it passed stay passed"
type ChalkosControlPlaneRotation struct {
	// ID names the rotation. A rotation whose ID status.rotations records as finished never runs
	// again, so the entry may stay in the list, as in git. IDs beginning with auto- are the
	// rotation policy's.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:XValidation:rule="!self.startsWith('auto-')",message="ids beginning with auto- are the rotation policy's"
	ID string `json:"id,omitempty"`

	// Kind is what the rotation replaces. It cannot change once set.
	// +required
	Kind RotationKind `json:"kind,omitempty"`

	// Proceed is how far the rotation may go past the pauses its kind asks for, in which the
	// operator acts before it goes on: issue client files, images or kubeconfigs from the new
	// values, or restart workloads that hold the old ones. It defaults to accept and can only be
	// raised.
	// +optional
	// +kubebuilder:default=accept
	Proceed RotationProceed `json:"proceed,omitempty"`
}

// ChalkosControlPlaneRotationPolicy starts rotations of the cluster's CAs before they expire.
// +kubebuilder:validation:MinProperties=1
type ChalkosControlPlaneRotationPolicy struct {
	// RotateBeforeSeconds starts a rotation of a CA once it expires within this many seconds, with
	// proceed finish: it skips the pauses in which the operator acts on the new values. Unset, no
	// rotation starts by itself. It must lie between a day and three years, less than the node CA's
	// five years of validity, so a CA a rotation just made is never due at once.
	// +optional
	// +kubebuilder:validation:Minimum=86400
	// +kubebuilder:validation:Maximum=94608000
	RotateBeforeSeconds *int32 `json:"rotateBeforeSeconds,omitempty"`
}

// ChalkosControlPlaneRotationStatus is the rotation that runs.
type ChalkosControlPlaneRotationStatus struct {
	// ID is the rotation's id: an entry's of spec.rotations, or auto-<kind>-<date> for one the
	// rotation policy started.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	ID string `json:"id,omitempty"`
	// Kind is what the rotation replaces.
	// +required
	Kind RotationKind `json:"kind,omitempty"`
	// Phase is the phase the rotation is in.
	// +required
	Phase RotationPhase `json:"phase,omitempty"`
	// Applied is true once every node confirmed the phase.
	// +optional
	Applied *bool `json:"applied,omitempty"`
	// WaitingFor is what keeps the rotation from moving on, as the Rotating condition says it;
	// empty when nothing does.
	// +optional
	// +kubebuilder:validation:MaxLength=1024
	WaitingFor string `json:"waitingFor,omitempty"`
	// StartedAt is when the rotation began.
	// +required
	StartedAt metav1.Time `json:"startedAt,omitempty,omitzero"`
	// Source says what started the rotation.
	// +required
	Source RotationSource `json:"source,omitempty"`
}

// RotationOutcome is a rotation the control plane finished.
type RotationOutcome struct {
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	ID string `json:"id,omitempty"`
	// +required
	Kind RotationKind `json:"kind,omitempty"`
	// +required
	Source RotationSource `json:"source,omitempty"`
	// FinishedAt is when the rotation ended.
	// +required
	FinishedAt metav1.Time `json:"finishedAt,omitempty,omitzero"`
}

// CertificateStatus is when a CA of the cluster's secrets expires.
type CertificateStatus struct {
	// Name is the CA's, as a node's status names it, such as "OS CA" or "etcd CA".
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	Name string `json:"name,omitempty"`
	// NotAfter is when the CA expires.
	// +required
	NotAfter metav1.Time `json:"notAfter,omitempty,omitzero"`
}

// ChalkosControlPlaneStatus is how far the cluster's control plane got.
type ChalkosControlPlaneStatus struct {
	// Selector is the label selector, in string format, that the scale subresource and tools
	// such as kubectl use to find the control planes' Machines. The string is in the same format
	// as the query-param syntax.
	// +optional
	Selector string `json:"selector,omitempty"`

	// Replicas is the total number of non-terminated Machines targeted by this control plane.
	// +optional
	Replicas *int32 `json:"replicas,omitempty"`

	// ReadyReplicas is the number of those Machines whose Ready condition is true.
	// +optional
	ReadyReplicas *int32 `json:"readyReplicas,omitempty"`

	// AvailableReplicas is the number of those Machines whose Available condition is true.
	// +optional
	AvailableReplicas *int32 `json:"availableReplicas,omitempty"`

	// UpToDateReplicas is the number of those Machines whose UpToDate condition is true.
	// +optional
	UpToDateReplicas *int32 `json:"upToDateReplicas,omitempty"`

	// Versions is the aggregated Kubernetes versions of the control plane's Machines, those being
	// deleted included, oldest first.
	// +optional
	// +listType=map
	// +listMapKey=version
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=100
	Versions []clusterv1.StatusVersion `json:"versions,omitempty"`

	// Version is the Kubernetes version of the control plane's Machines.
	//
	// Deprecated: This field is deprecated and is going to be removed in a future API version.
	// Please use status.versions instead.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	Version string `json:"version,omitempty"`

	// Initialization reports the control plane's initialization, as the Cluster API contract
	// reads it.
	// +optional
	Initialization ChalkosControlPlaneInitialization `json:"initialization,omitempty,omitzero"`

	// BootstrappedMachine is the control-plane Machine that Bootstrap was called on, recorded
	// before the call so that a retry after a crash does not call Bootstrap on a second Machine.
	// +optional
	BootstrappedMachine string `json:"bootstrappedMachine,omitempty"`

	// KubeconfigExpiresAt is when the kubeconfig Secret's client certificate expires.
	// +optional
	KubeconfigExpiresAt *metav1.Time `json:"kubeconfigExpiresAt,omitempty"`

	// LastRevokedPruneTime is when the controller last asked a control plane to drop the revoked
	// nodes nothing lets back in, whether or not that succeeded. It asks after each revocation
	// of a control plane's node and otherwise once a day, which also prunes the workers'
	// revocations.
	// +optional
	LastRevokedPruneTime *metav1.Time `json:"lastRevokedPruneTime,omitempty"`

	// ObservedFiles are the cluster-wide documents the control plane's Machines were made from,
	// as a control-plane Machine installs them: spec.files with the fields the controllers fill
	// from the Cluster, the Cluster document's endpoint, ipFamilies, podCIDRs and serviceCIDRs,
	// but without a Machine's own Node document and without Secret documents, and with the
	// image's defaults written out, so that an image defaulting a field every node holds alike
	// differently shows as a change. They are one YAML stream of JSON documents separated by ---,
	// recorded once a Machine exists and none is out of date or being deleted. While the
	// documents a new Machine would get differ from them, the controllers compare the two for
	// changes to fields every node of the cluster holds alike, which hold every new Machine.
	// +optional
	ObservedFiles string `json:"observedFiles,omitempty"`

	// LastRemediation is the last remediation of a Machine: the one in progress, or the latest a
	// replacement records.
	// +optional
	LastRemediation LastRemediationStatus `json:"lastRemediation,omitempty,omitzero"`

	// Rotation is the rotation that runs, as the cluster's secrets Secret records it; unset while
	// none does.
	// +optional
	Rotation *ChalkosControlPlaneRotationStatus `json:"rotation,omitempty"`

	// Rotations are the last 16 rotations the control plane finished, the newest last, as the
	// cluster's secrets Secret records them. A rotation of an id listed here never runs again.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=16
	Rotations []RotationOutcome `json:"rotations,omitempty"`

	// Certificates are when the CAs of the cluster's secrets expire: the OS CA, the node CA, then
	// the Kubernetes, front-proxy, etcd and kubelet serving CAs.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=16
	Certificates []CertificateStatus `json:"certificates,omitempty"`

	// Conditions are the ChalkosControlPlane's current observations. Known condition types are
	// Available, Initialized, MachinesReady, ScalingUp, ScalingDown, RollingOut, Remediating,
	// Rotating, CertificatesExpiring, EtcdClusterHealthy, ControlPlaneComponentsHealthy, Deleting
	// and Paused.
	// +optional
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:validation:MaxItems=32
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// ObservedGeneration is the generation the status describes.
	// +optional
	// +kubebuilder:validation:Minimum=1
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// ChalkosControlPlaneInitialization reports the control plane's initialization, as the Cluster
// API contract reads it.
// +kubebuilder:validation:MinProperties=1
type ChalkosControlPlaneInitialization struct {
	// ControlPlaneInitialized is true once the first control plane's Machine has applied the
	// cluster's add-ons and the control plane can accept requests.
	// +optional
	ControlPlaneInitialized *bool `json:"controlPlaneInitialized,omitempty"`
}

// LastRemediationStatus is a remediation of a control-plane Machine.
type LastRemediationStatus struct {
	// Machine is the remediated Machine's name.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Machine string `json:"machine,omitempty"`

	// Time is when the remediation started.
	// +required
	Time metav1.Time `json:"time,omitempty,omitzero"`

	// RetryCount is how many retries the remediation's sequence counts.
	// +required
	// +kubebuilder:validation:Minimum=0
	RetryCount *int32 `json:"retryCount,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:path=chalkoscontrolplanes,scope=Namespaced,categories=cluster-api
// +kubebuilder:subresource:status
// +kubebuilder:subresource:scale:specpath=.spec.replicas,statuspath=.status.replicas,selectorpath=.status.selector
// +kubebuilder:printcolumn:name="Cluster",type="string",JSONPath=".metadata.labels['cluster\\.x-k8s\\.io/cluster-name']",description="Cluster"
// +kubebuilder:printcolumn:name="Available",type="string",JSONPath=`.status.conditions[?(@.type=="Available")].status`,description="The control plane passes all availability checks"
// +kubebuilder:printcolumn:name="Desired",type="integer",JSONPath=".spec.replicas",description="The desired number of control planes"
// +kubebuilder:printcolumn:name="Replicas",type="integer",JSONPath=".status.replicas",description="The number of control planes"
// +kubebuilder:printcolumn:name="Ready",type="integer",JSONPath=".status.readyReplicas",description="The number of control planes with the Ready condition true"
// +kubebuilder:printcolumn:name="Initialized",type="boolean",JSONPath=".status.initialization.controlPlaneInitialized",description="The control plane can accept requests"
// +kubebuilder:printcolumn:name="Paused",type="string",JSONPath=`.status.conditions[?(@.type=="Paused")].status`,description="Reconciliation paused",priority=10
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp",description="Time since creation of ChalkosControlPlane"
// +kubebuilder:printcolumn:name="Version",type="string",JSONPath=".spec.version",description="The Kubernetes version of the control plane"

// ChalkosControlPlane is the control-plane provider's contribution to a Cluster: the chalkos
// image and documents its control-plane Machines install, and how many of them there are.
type ChalkosControlPlane struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the desired state of ChalkosControlPlane.
	// +required
	Spec ChalkosControlPlaneSpec `json:"spec,omitempty,omitzero"`

	// Status is the observed state of ChalkosControlPlane.
	// +optional
	Status ChalkosControlPlaneStatus `json:"status,omitempty,omitzero"`
}

// GetConditions returns the ChalkosControlPlane's conditions.
func (c *ChalkosControlPlane) GetConditions() []metav1.Condition {
	return c.Status.Conditions
}

// SetConditions sets the ChalkosControlPlane's conditions.
func (c *ChalkosControlPlane) SetConditions(conditions []metav1.Condition) {
	c.Status.Conditions = conditions
}

// +kubebuilder:object:root=true

// ChalkosControlPlaneList contains a list of ChalkosControlPlane.
type ChalkosControlPlaneList struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []ChalkosControlPlane `json:"items"`
}

func init() {
	objectTypes = append(objectTypes, &ChalkosControlPlane{}, &ChalkosControlPlaneList{})
}
