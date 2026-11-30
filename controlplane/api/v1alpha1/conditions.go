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

import clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"

// ChalkosControlPlane's condition types.
const (
	// AvailableCondition reports whether the control plane passes all availability checks: at
	// least one control-plane Machine installed and reachable as its node, with a healthy etcd
	// member where chalkos manages etcd.
	AvailableCondition = "Available"

	// InitializedCondition reports whether the control plane is functional enough to accept
	// requests, as the Cluster API contract reads it to start provisioning the rest of the
	// cluster.
	InitializedCondition = "Initialized"

	// MachinesReadyCondition surfaces detail of issues on the control planes' Machines, if any.
	MachinesReadyCondition = "MachinesReady"

	// ScalingUpCondition reports whether the control plane has fewer Machines than Spec.Replicas
	// asks for.
	ScalingUpCondition = clusterv1.ScalingUpCondition

	// DeletingCondition reports whether the ChalkosControlPlane is being deleted, and how far its
	// deletion got.
	DeletingCondition = clusterv1.DeletingCondition

	// PausedCondition reports whether reconciliation of the ChalkosControlPlane is paused.
	PausedCondition = "Paused"
)

// Reasons for the Available condition.
const (
	// AvailableReason documents a ChalkosControlPlane that is available.
	AvailableReason = "Available"

	// NotAvailableReason documents a ChalkosControlPlane that is not available.
	NotAvailableReason = "NotAvailable"
)

// Reasons for the Initialized condition.
const (
	// InitializedReason documents a ChalkosControlPlane that has been initialized.
	InitializedReason = "Initialized"

	// NotInitializedReason documents a ChalkosControlPlane that has not been initialized yet.
	NotInitializedReason = "NotInitialized"
)

// Reasons for the ScalingUp condition.
const (
	// ScalingUpReason documents a ChalkosControlPlane with fewer Machines than Spec.Replicas
	// asks for.
	ScalingUpReason = "ScalingUp"

	// NotScalingUpReason documents a ChalkosControlPlane with at least as many Machines as
	// Spec.Replicas asks for.
	NotScalingUpReason = "NotScalingUp"
)

// The ScalingUp condition also takes FixedFieldChangedReason, VersionSkewReason or
// InvalidFilesReason, when the control plane refuses to create a Machine while every Machine is
// up to date; it is true then while the control plane has fewer Machines than Spec.Replicas asks
// for.

// Reasons documenting why a ChalkosControlPlane's Machine cannot be installed, used across its
// conditions.
const (
	// ConfigRefusedReason documents a ChalkosControlPlane whose Files the controller refused,
	// because they set a field the controllers own. It is the same reason name the bootstrap
	// provider uses for the same situation.
	ConfigRefusedReason = "ConfigRefused"

	// ImageRefusedReason documents a ChalkosControlPlane whose Image the machine's OS check
	// authority refused.
	ImageRefusedReason = "ImageRefused"
)

// Reasons for the MachinesReady condition.
const (
	// MachinesReadyReason documents a ChalkosControlPlane whose Machines are all ready.
	MachinesReadyReason = "Ready"

	// MachinesNotReadyReason documents a ChalkosControlPlane with Machines that are not ready.
	MachinesNotReadyReason = "NotReady"

	// NoReplicasReason documents a ChalkosControlPlane without Machines.
	NoReplicasReason = "NoReplicas"
)

// More reasons for the Initialized condition.
const (
	// BootstrappedMachineGoneReason documents a ChalkosControlPlane whose bootstrapped Machine is
	// gone before the control plane was initialized; the controller bootstraps a new first Machine.
	BootstrappedMachineGoneReason = "BootstrappedMachineGone"

	// BootstrapRefusedReason documents a ChalkosControlPlane whose first Machine refused the
	// bootstrap, as one whose Kubernetes files are not prepared yet. The controller tries again.
	BootstrapRefusedReason = "BootstrapRefused"
)

// Reasons for the Deleting condition.
const (
	// NotDeletingReason documents a ChalkosControlPlane that is not being deleted.
	NotDeletingReason = clusterv1.NotDeletingReason

	// DeletingWaitingForWorkersDeletionReason documents a ChalkosControlPlane whose deletion waits for
	// the cluster's worker Machines and MachinePools to be deleted, before it deletes its own Machines.
	DeletingWaitingForWorkersDeletionReason = clusterv1.ClusterDeletingWaitingForWorkersDeletionReason

	// DeletingWaitingForMachineDeletionReason documents a ChalkosControlPlane whose deletion waits
	// for its Machines to be deleted.
	DeletingWaitingForMachineDeletionReason = "WaitingForMachineDeletion"

	// DeletionCompletedReason documents a ChalkosControlPlane whose Machines are deleted, so that
	// its finalizer is removed.
	DeletionCompletedReason = clusterv1.DeletionCompletedReason
)

// ScalingDownCondition reports whether the control plane removes a Machine: it has more Machines
// than Spec.Replicas asks for, or a Machine is being deleted and its pre-terminate hook runs.
const ScalingDownCondition = "ScalingDown"

// Reasons for the ScalingDown condition.
const (
	// ScalingDownReason documents a ChalkosControlPlane that removes a Machine; the message names
	// the Machine and the step it waits on.
	ScalingDownReason = "ScalingDown"

	// ScalingDownWaitingReason documents a ChalkosControlPlane with more Machines than
	// Spec.Replicas asks for that may not start a step yet, as while a Machine has not joined or
	// etcd is not healthy; the message says why.
	ScalingDownWaitingReason = "WaitingToScaleDown"

	// RevokedListFullReason documents a ChalkosControlPlane whose Machine being removed waits
	// because the list of revoked nodes has no room for its node, even after PruneRevoked; the
	// message names the CA rotations that make room.
	RevokedListFullReason = "RevokedListFull"

	// NotScalingDownReason documents a ChalkosControlPlane that removes no Machine.
	NotScalingDownReason = "NotScalingDown"
)

// RollingOutCondition reports whether the control plane has Machines that are not up to date:
// made from another version, image, files or infrastructure template, or created before
// spec.rollout.after. It is true while at least one Machine is not up to date, also while the
// next step waits or a guard refuses the change, and false once every Machine is up to date.
const RollingOutCondition = clusterv1.RollingOutCondition

// Reasons for the RollingOut condition.
const (
	// RollingOutReason documents a ChalkosControlPlane that steps through replacing its Machines
	// not up to date; the message counts them.
	RollingOutReason = clusterv1.RollingOutReason

	// RollingOutWaitingReason documents a ChalkosControlPlane with Machines not up to date whose
	// next step waits: for a Machine to join, for etcd's health, for a Machine's removal, or to
	// read the image a change of the files is checked against. The message says which.
	RollingOutWaitingReason = "WaitingToRollOut"

	// FixedFieldChangedReason documents a ChalkosControlPlane whose documents for a new Machine
	// change a field that every node of the cluster holds alike, such as the Cluster's domain,
	// against status.observedFiles, through spec.files or the Cluster's network and endpoint. It
	// creates no Machine until the change is reverted; the message names the documents, fields
	// and values. With a Machine not up to date, RollingOut stays true with this reason. With every
	// Machine up to date, as when the change came only through the CAPI Cluster's clusterNetwork
	// or controlPlaneEndpoint, the refusal shows on ScalingUp with this reason instead.
	FixedFieldChangedReason = "FixedFieldChanged"

	// VersionSkewReason documents a ChalkosControlPlane whose spec.version is more than one minor
	// newer than one of its Machines, being deleted included, of an older minor or of another major,
	// or that is no Kubernetes version; RollingOut stays true. It creates no Machine until the
	// version is one it can upgrade to.
	VersionSkewReason = "VersionSkew"

	// InvalidFilesReason documents a ChalkosControlPlane whose spec.files, with the fields filled
	// from the Cluster, cannot be made into a control-plane Machine's documents, as when they set a
	// field Cluster API owns; whose replacement Machine's documents the target image refuses; or
	// whose status.observedFiles cannot be compared with them. It creates no Machine until the
	// files, the image or the Cluster are fixed, or the record is cleared; the message says which. RollingOut stays true with this reason while a Machine is not up to date;
	// otherwise ScalingUp takes it.
	InvalidFilesReason = "InvalidFiles"

	// NotRollingOutReason documents a ChalkosControlPlane whose Machines are all up to date.
	NotRollingOutReason = clusterv1.NotRollingOutReason
)

// RemediatingCondition reports whether the control plane remediates Machines: true while a
// MachineHealthCheck marked one unhealthy and left it to the control plane, with HealthCheckSucceeded
// and OwnerRemediated False, aggregating those Machines' OwnerRemediated conditions.
const RemediatingCondition = clusterv1.RemediatingCondition

// Reasons for the Remediating condition.
const (
	// RemediatingReason documents a ChalkosControlPlane with Machines to remediate.
	RemediatingReason = clusterv1.RemediatingReason

	// NotRemediatingReason documents a ChalkosControlPlane without Machines to remediate; the
	// message names unhealthy Machines a MachineHealthCheck did not leave to it.
	NotRemediatingReason = clusterv1.NotRemediatingReason

	// RemediatingInternalErrorReason documents a Remediating condition that could not be computed.
	RemediatingInternalErrorReason = clusterv1.InternalErrorReason
)

// RotatingCondition reports whether a rotation of the cluster's CAs or keys runs: true from its
// begin to its end, with what it waits for.
const RotatingCondition = "Rotating"

// Reasons for the Rotating condition.
const (
	// RotatingReason documents a rotation that moves on, or whose last step failed; the message
	// says its phase or the error.
	RotatingReason = "Rotating"
	// RotationWaitingForProceedReason documents a rotation paused at a pause its entry's proceed
	// does not pass; the message names the proceed that does.
	RotationWaitingForProceedReason = "WaitingForProceed"
	// RotationWaitingForNodesReason documents a rotation waiting for nodes to confirm its phase,
	// for a Machine's install or for a control-plane Machine's deletion; the message names them.
	RotationWaitingForNodesReason = "WaitingForNodes"
	// RotationWaitingForGuardReason documents a rotation waiting before its finish, as for the
	// cluster's token lifetime after the switch of the service-account key, by which every token of
	// the old key has expired; the message says what for.
	RotationWaitingForGuardReason = "WaitingForGuard"
	// NotRotatingReason documents a control plane that runs no rotation; the message says what a
	// rotation waiting to begin waits for.
	NotRotatingReason = "NotRotating"
	// RotatingInternalErrorReason documents a rotation step that could not run, as when a
	// Machine's documents could not be built; the message says why.
	RotatingInternalErrorReason = clusterv1.InternalErrorReason
)

// CertificatesExpiringCondition reports whether a CA of the cluster's secrets is within its
// warning window, a year before it expires or 18 months for the node CA, as chalkd reports it.
// The message names each such CA, its date and the rotation that replaces it.
const CertificatesExpiringCondition = "CertificatesExpiring"

// Reasons for the CertificatesExpiring condition.
const (
	CertificatesExpiringReason    = "CertificatesExpiring"
	CertificatesNotExpiringReason = "NotExpiring"
)

// NodeCertificatesRenewedCondition reports whether the control plane renewed the node
// certificate of every worker that was due when it last looked. The controller issues a worker's
// node certificate from the node CA a day before two thirds of its lifetime have passed, when its
// chalkd would ask for one, and delivers it to the worker's chalkd, so a worker does not depend on reaching a control plane's chalkd
// through the cluster's endpoint to renew it. Control planes renew their own.
const NodeCertificatesRenewedCondition = "NodeCertificatesRenewed"

// Reasons for the NodeCertificatesRenewed condition.
const (
	// NodeCertificatesRenewedReason documents that no worker's renewal failed when the controller
	// last looked. The message names the workers whose renewal the node CA's expiry stops, and
	// says to rotate the node CA; it is empty when there are none.
	NodeCertificatesRenewedReason = "Renewed"
	// NodeCertificateRenewalFailedReason documents a worker whose node certificate is due and could
	// not be renewed, or could not be read; the message names the workers and why. A worker that
	// does not answer is no failure: it is read again at the next look.
	NodeCertificateRenewalFailedReason = "RenewalFailed"
)

// Reasons of a control-plane Machine's OwnerRemediated condition, which a MachineHealthCheck
// creates and the control plane sets while it remediates the Machine. They are the reasons Cluster
// API's own control plane uses.
const (
	// MachineCannotBeRemediatedReason documents a Machine the control plane may not remediate now
	// and that needs a change to be remediated: a control plane of one Machine, one with no other
	// Machine whose control-plane components are healthy, one whose removal loses etcd's quorum, or
	// maxRetry reached.
	MachineCannotBeRemediatedReason = "CannotBeRemediated"

	// MachineRemediationDeferredReason documents a Machine whose remediation waits: for another
	// remediation, a Machine's deletion or join, etcd's members while they cannot be listed,
	// retryPeriodSeconds, a guard that keeps any replacement from being created, or the image's
	// check of the replacement's documents.
	MachineRemediationDeferredReason = "RemediationDeferred"

	// MachineRemediationMachineDeletingReason documents a Machine the control plane deleted to
	// replace it.
	MachineRemediationMachineDeletingReason = "MachineDeleting"

	// MachineRemediationInternalErrorReason documents a Machine whose deletion failed.
	MachineRemediationInternalErrorReason = clusterv1.InternalErrorReason
)

// The health conditions of a control-plane Machine, under the names Cluster API's own control
// plane gives them, so that a MachineHealthCheck's unhealthyMachineConditions work alike.
const (
	// MachineEtcdMemberHealthyCondition reports whether the Machine's etcd member is a healthy
	// voter, as a control plane lists etcd's members.
	MachineEtcdMemberHealthyCondition = "EtcdMemberHealthy"

	// MachineAPIServerPodHealthyCondition reports whether the Machine's kube-apiserver pod is
	// Ready, as chalkd reports it.
	MachineAPIServerPodHealthyCondition = "APIServerPodHealthy"

	// MachineControllerManagerPodHealthyCondition reports the same of kube-controller-manager.
	MachineControllerManagerPodHealthyCondition = "ControllerManagerPodHealthy"

	// MachineSchedulerPodHealthyCondition reports the same of kube-scheduler.
	MachineSchedulerPodHealthyCondition = "SchedulerPodHealthy"

	// MachineEtcdPodHealthyCondition reports the same of etcd.
	MachineEtcdPodHealthyCondition = "EtcdPodHealthy"
)

// MachineReadinessGates are the conditions every control-plane Machine's Ready waits for, as
// Cluster API's own control plane sets them with an etcd it manages. A Machine made without
// them gets each once its condition is inspected, as addReadinessGates in the controller tells.
var MachineReadinessGates = []clusterv1.MachineReadinessGate{
	{ConditionType: MachineAPIServerPodHealthyCondition},
	{ConditionType: MachineControllerManagerPodHealthyCondition},
	{ConditionType: MachineSchedulerPodHealthyCondition},
	{ConditionType: MachineEtcdPodHealthyCondition},
	{ConditionType: MachineEtcdMemberHealthyCondition},
}

// Reasons for the EtcdMemberHealthy condition.
const (
	// MachineEtcdMemberHealthyReason documents a Machine whose member is a healthy voter.
	MachineEtcdMemberHealthyReason = "Healthy"

	// MachineEtcdMemberNotHealthyReason documents a Machine without a member, with a learner, or
	// whose member does not answer.
	MachineEtcdMemberNotHealthyReason = "NotHealthy"

	// MachineEtcdMemberInspectionFailedReason documents a Machine whose member could not be told:
	// it is not installed, or no control plane lists etcd's members.
	MachineEtcdMemberInspectionFailedReason = clusterv1.InspectionFailedReason

	// MachineEtcdMemberDeletingReason documents a Machine being deleted.
	MachineEtcdMemberDeletingReason = "Deleting"
)

// Reasons for the APIServerPodHealthy, ControllerManagerPodHealthy, SchedulerPodHealthy and
// EtcdPodHealthy conditions.
const (
	// MachinePodRunningReason documents a pod that is Ready.
	MachinePodRunningReason = "Running"

	// MachinePodProvisioningReason documents a pod that is not Ready, or a Machine whose node has
	// not bootstrapped or joined the cluster.
	MachinePodProvisioningReason = "Provisioning"

	// MachinePodDoesNotExistReason documents a component without a mirror pod.
	MachinePodDoesNotExistReason = "DoesNotExist"

	// MachinePodInspectionFailedReason documents a pod that could not be told: the Machine is not
	// installed, its node does not answer, or it cannot read its pods.
	MachinePodInspectionFailedReason = clusterv1.InspectionFailedReason

	// MachinePodDeletingReason documents a Machine being deleted.
	MachinePodDeletingReason = "Deleting"
)

// EtcdClusterHealthyCondition aggregates the Machines' EtcdMemberHealthy conditions, as Cluster
// API's own control plane does, and is False also while etcd has a member that no Machine owns.
const EtcdClusterHealthyCondition = "EtcdClusterHealthy"

// Reasons for the EtcdClusterHealthy condition.
const (
	// EtcdClusterHealthyReason documents a healthy etcd.
	EtcdClusterHealthyReason = "Healthy"

	// EtcdClusterNotHealthyReason documents an etcd that is not; the message lists what.
	EtcdClusterNotHealthyReason = "NotHealthy"

	// EtcdClusterHealthUnknownReason documents an etcd whose members are unknown, as while no
	// control plane lists them.
	EtcdClusterHealthUnknownReason = "HealthUnknown"

	// EtcdClusterInspectionFailedReason documents an etcd that cannot be inspected yet: the Cluster
	// has no controlPlaneEndpoint or the control plane is not initialized.
	EtcdClusterInspectionFailedReason = clusterv1.InspectionFailedReason
)

// ControlPlaneComponentsHealthyCondition aggregates the Machines' APIServerPodHealthy,
// ControllerManagerPodHealthy, SchedulerPodHealthy and EtcdPodHealthy conditions, as Cluster API's
// own control plane does.
const ControlPlaneComponentsHealthyCondition = "ControlPlaneComponentsHealthy"

// Reasons for the ControlPlaneComponentsHealthy condition.
const (
	// ControlPlaneComponentsHealthyReason documents healthy components on every Machine.
	ControlPlaneComponentsHealthyReason = "Healthy"

	// ControlPlaneComponentsNotHealthyReason documents a component that is not; the message lists
	// the Machines and pods.
	ControlPlaneComponentsNotHealthyReason = "NotHealthy"

	// ControlPlaneComponentsHealthUnknownReason documents components whose health is unknown, as
	// on a Machine whose node does not answer.
	ControlPlaneComponentsHealthUnknownReason = "HealthUnknown"

	// ControlPlaneComponentsInspectionFailedReason documents components that cannot be inspected
	// yet: the Cluster has no controlPlaneEndpoint or the control plane is not initialized.
	ControlPlaneComponentsInspectionFailedReason = clusterv1.InspectionFailedReason
)
