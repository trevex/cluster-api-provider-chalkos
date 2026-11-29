# cluster-api-provider-chalkos

[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/trevex/cluster-api-provider-chalkos/badge)](https://scorecard.dev/viewer/?uri=github.com/trevex/cluster-api-provider-chalkos)

Cluster API bootstrap and control-plane providers for [chalkos](https://github.com/trevex/chalkos),
the API-driven, immutable NixOS-based Linux distribution. The bootstrap provider installs a
Machine's chalkos node over chalkd's API. The control-plane provider creates a cluster's
control-plane Machines one at a time, bootstraps the cluster on the first, and keeps the cluster's
kubeconfig Secret current. See [`lab/`](lab/) for a KubeVirt-based lab that runs both providers
against chalkos virtual machines end to end, from released images without building anything.

## Status and limitations

The providers are alpha. Their API is `v1alpha1` and may change between releases without a
conversion path.

What works:

- Creating a cluster: the control-plane Machines one at a time, then the workers of
  MachineDeployments.
- Scaling the control plane up, one Machine at a time, each after the one before it joined etcd.
- Removing a Machine: a pre-terminate hook takes its node out of etcd and revokes it before
  Cluster API deletes the Machine's infrastructure, as [Removing Machines](#removing-machines)
  describes. This covers scaling a MachineDeployment down and deleting a Machine by hand.
- Scaling the control plane down, one Machine at a time, once every Machine joined and etcd lists
  one healthy member per Machine. Machines that are not up to date go first: among them, one that
  etcd lists no voting member of, else the oldest. Such a Machine goes without that wait, as
  [How to recover from a replacement that never joins](#how-to-recover-from-a-replacement-that-never-joins)
  describes. The Machine being deleted may hold the one unhealthy member when etcd has three
  members or more.
- Rolling out a changed version, image, files or infrastructure template of the control plane,
  one Machine at a time, oldest first, as [Rolling out changes](#rolling-out-changes) describes.
  A change of a field that every node of the cluster holds alike, such as the Cluster's domain,
  or a version change of more than one Kubernetes minor is refused before any Machine is created.
- Workers that wait for the control plane's upgrade when their version is of a newer minor.
- Remediating the control-plane Machines that a MachineHealthCheck marks unhealthy, one at a
  time, as Cluster API's own control plane does, and the health conditions such a check watches,
  as [Remediating control planes](#remediating-control-planes) describes. etcd members that no
  Machine owns are removed. A MachineHealthCheck remediates the workers of a MachineDeployment as
  usual: their MachineSet deletes the unhealthy Machine, whose hook revokes its node, and creates
  a new one.
- Rotating the cluster's CAs and keys, one rotation at a time, as
  [Rotating CAs and keys](#rotating-cas-and-keys) describes: the OS CA, the node CA, the
  Kubernetes CAs, the service-account key and the encryption key. Machines are created, replaced
  and deleted during a rotation, and the kubeconfig Secret follows each of its phases. The CAs'
  expiry is reported, and an opt-in policy rotates them before they expire.
- Renewing the nodes' node certificates: control planes renew their own, and the control plane
  issues each worker a new one from the node CA before it expires, as
  [Node certificates](#node-certificates) describes, so the cluster's endpoint needs to forward
  only the API server's port.
- Replacing the only Machine of a one-replica control plane by deleting it: the replacement
  joins etcd before the old Machine leaves it.
- Deleting a cluster: the control plane waits until the cluster's worker Machines and
  MachinePools are deleted, then deletes its own Machines. Deleting the Cluster deletes them in
  this order, and no node leaves etcd or is revoked. A ChalkosControlPlane deleted on its own
  deletes no workers: it waits until someone else deletes them.

What does not work yet:

- Rolling the workers when the ChalkosControlPlane's files change. Workers keep the cluster-wide
  documents they were installed with; change the MachineDeployment's template, or set its
  `spec.rollout.after`, to replace them.
- etcd's alarms, such as `NOSPACE`: chalkd does not report them, so `EtcdMemberHealthy` says
  only whether the member answers.
- Stopping a rotation once it began, and rotating the nodes' own node certificates.

The end-to-end test covers one control plane and one worker on KubeVirt through
[CAPK](https://github.com/kubernetes-sigs/cluster-api-provider-kubevirt), with the workers scaled
to two and back to one, and a rotation of the Kubernetes CAs while a worker joins; `make e2e-ha`
scales the control plane to three, rotates the OS CA with a pause, remediates a control plane whose
VM stops, rolls it twice and scales it back to one, as
[End-to-end test](#end-to-end-test) describes. Other infrastructure providers, ClusterClass
topologies and worker rollouts are untested. An infrastructure provider must report each
Machine's `providerID` and an `InternalIP` address that the managers can reach: the providers
talk to chalkd on that address.

## How the providers fit together

The two providers ship together and work only together. The control-plane provider creates a
ChalkosConfig for each control-plane Machine. The bootstrap provider watches ChalkosControlPlanes
and reads the cluster-wide documents from them, so it refuses a Machine whose Cluster names
another kind of control plane in `spec.controlPlaneRef`.

The API has four kinds:

| Kind | Provider | What it holds |
| --- | --- | --- |
| `ChalkosControlPlane` | control plane | `replicas` (odd, default 1), `version`, `image`, `imagePullSecretRef`, `machineTemplate` with the infrastructure template, `rollout` with `after` and `strategy.rollingUpdate.maxSurge`, `files` with the cluster-wide chalkos documents, `kubeconfig.ttlSeconds`, `rotations` (each `id`, `kind` and `proceed`) and `rotationPolicy.rotateBeforeSeconds`. |
| `ChalkosControlPlaneTemplate` | control plane | The same without `replicas`, `version`, the infrastructure reference and `rotations`, for a ClusterClass. It has `rotationPolicy`; rotations are operations on one cluster, so the template has none. |
| `ChalkosConfig` | bootstrap | One Machine's `image`, `imagePullSecretRef` and the `files` of its pool, such as a Node's labels and taints. |
| `ChalkosConfigTemplate` | bootstrap | The ChalkosConfig that a MachineDeployment or MachineSet clones for each Machine. |

Every `image` names a chalkos image by digest, `repository@sha256:…`. A `files` entry is a chalkos
config document, written inline in the object. The ChalkosControlPlane's `files` must hold the
`kubernetes.chalkos.dev` Cluster document. The providers set the fields they own from the Cluster
API objects and refuse documents that set them: the Node's type and providerID, the Cluster's
endpoint, and its IP families and pod and service ranges when the Cluster's `clusterNetwork` gives
ranges. [`lab/cluster.yaml.tmpl`](lab/cluster.yaml.tmpl) is a complete example of a Cluster with
one control plane and a MachineDeployment of one worker.

## Removing Machines

Every chalkos Machine carries the pre-terminate hook
`pre-terminate.delete.hook.machine.cluster.x-k8s.io/chalkos`. Its value names the provider that
runs it: `control-plane-chalkos` on control-plane Machines and `bootstrap-chalkos` on workers.
Cluster API drains a deleted Machine and then keeps its infrastructure until no pre-terminate hook
is left. The provider runs the hook only once Cluster API waits for it, so the kubelet can still
report while its pods are evicted:

- A worker's node is revoked through the first control plane that answers.
- A control plane leaves etcd. When its node cannot be reached, or refuses to leave while another
  control plane lists its member as unhealthy, another control plane removes its etcd member
  instead. Then its node is revoked through another control plane. The control-plane provider
  runs the hooks of its Machines one at a time, oldest deletion first.

Then the provider removes the annotation, and Cluster API deletes the infrastructure and the Node.
A revoked node can no longer renew its certificates or change anything in the cluster;
[Kubernetes certificates](https://github.com/trevex/chalkos/blob/main/docs/how-it-works/kubernetes/certificates.md#revoking-a-node-cuts-off-its-writes-and-renewals)
in the chalkos docs lists what the revocation blocks. A control plane's disk also held the
cluster's CA keys, which no revocation takes back: when a removed control plane's disk may be
read by someone else, rotate the cluster's CAs and keys, as
[Rotating CAs and keys](#rotating-cas-and-keys) describes.

Some Machines skip the steps:

- A Machine whose machine the bootstrap provider never reached to install loses its hook at
  once: it never received certificates.
- The last Machine of a ChalkosControlPlane that is being deleted, or that is not initialized,
  neither leaves etcd nor is revoked.
- A control-plane Machine that is etcd's last voter, such as the only Machine of an initialized
  one-replica control plane, keeps its hook until another Machine has joined etcd as a healthy
  voting member. The control plane creates the replacement as soon as the Machine is deleted, so
  deleting that Machine replaces it. The waiting Machine holds back no other hook: a replacement
  that never joins can be deleted, its etcd learner is removed through the waiting Machine, and
  the control plane creates the next replacement.
- Deleting the Cluster removes every hook at once: nothing leaves etcd and nothing is revoked.

A step that cannot finish, such as a leave that etcd refuses for its quorum or a revocation that
no control plane answers, keeps the hook, records a Warning event and runs again 30 seconds later.
Every step can be repeated safely. A Machine that waits as etcd's last voter records no Warning
event; it checks again every 30 seconds.

A node whose own etcd member does not answer, for example after it lost its pinned address,
refuses to leave etcd. When the other control planes list that member as unhealthy, one of them
removes it, as for an unreachable node. When they list it as healthy, the hook waits. Remove the
member through another control plane with `chalkctl etcd remove-member <node>`, or with
`chalkctl etcd leave <node> --through-others`. The node is then no etcd member, and the hook goes
on with the revocation.

### What the conditions say

A worker's ChalkosConfig reports its hook in the condition `NodeRemoved`:

| Status | Reason | Meaning |
| --- | --- | --- |
| False | `Revoking` | A control plane refused the revocation, or it failed. The message names each control plane tried and its answer; one that cannot be reached reads as "unreachable", and the manager's log has the full error. |
| False | `WaitingForControlPlane` | No control plane could be reached, none has an address, or the cluster's secrets are gone. |
| False | `RevokedListFull` | The list of revoked nodes has no room, even after the provider pruned it. See [The list of revoked nodes](#the-list-of-revoked-nodes). |
| True | `Done` | The node was revoked, and the message names the control plane and the list's fill level. Or the node needs no revocation, because its machine was never reached or the Cluster is being deleted. |

The ChalkosControlPlane reports control-plane removals in the condition `ScalingDown`:

| Status | Reason | Meaning |
| --- | --- | --- |
| True | `ScalingDown` | A Machine is being removed. The message names the Machine and the step it waits on: its drain ("is drained before it leaves etcd"), a leave that its node refuses, an etcd member that no other control plane removes, a revocation that no control plane answers, or a Machine that is etcd's last voter: it "waits for its replacement control plane to join etcd", or "waits for a control plane to list etcd's members" when none answers. The messages of a leave refused as a node's own etcd member does not answer, and of a wait that may last for good, name what to run or the annotation to remove. A node that cannot be reached reads as "unreachable"; the manager's log has the full error. |
| True | `RevokedListFull` | The Machine's node is not revoked because the list of revoked nodes has no room, even after the provider pruned it. |
| False | `WaitingToScaleDown` | The control plane has more Machines than `replicas`, but may not delete one yet: a Machine has not joined the cluster, or etcd does not list one healthy voting member per Machine. The message says which. |
| False | `NotScalingDown` | No Machine is being removed. |

While the ChalkosControlPlane itself is being deleted, `ScalingDown` stays `NotScalingDown` and
the `Deleting` condition, with the reason `WaitingForMachineDeletion`, carries the message of the
hook that waits. Both providers also record events on the ChalkosConfig or ChalkosControlPlane,
such as `NodeRevoked`, `ControlPlaneRemoved` and `PreTerminateHookWaits`.

### The list of revoked nodes

chalkos keeps the cluster's revoked nodes in one list, the ConfigMap
`kube-system/chalkos-revoked-nodes`, of a fixed capacity. A control plane reports the list's
length and capacity in its Kubernetes status. Each entry stores when it expires: once the node's
last certificate has expired, plus a margin. chalkd does not prune the list on its own; the
control-plane provider calls `PruneRevoked` through a control plane:

- after each revocation of a control plane,
- once a day otherwise, which covers the workers' revocations; `status.lastRevokedPruneTime` on
  the ChalkosControlPlane records the last attempt,
- before a hook that finds the list full tries the revocation again, at most every five minutes.
  The bootstrap provider does the same for a worker's hook, at most every five minutes for the
  workers of a Cluster; it keeps the time of the last prune in memory, so a restarted manager
  prunes once more.

`PruneRevoked` drops the expired entries and those revoked before both the cluster's OS CA and its
Kubernetes CA were made. A prune that fails is logged and recorded as a Warning event
`PruneRevokedFailed`; it never holds a hook. When the list stays full, the hook waits with the
reason `RevokedListFull`. Rotating the OS CA and the Kubernetes CAs makes room, since the next
prune drops every node revoked before them. For a worker, add entries of the kinds `os-ca` and
`kubernetes-ca` to the ChalkosControlPlane's `spec.rotations`, as
[Rotating CAs and keys](#rotating-cas-and-keys) describes. A rotation waits while a control-plane
Machine is being deleted, so for a control plane, remove the hook by hand as below, or rotate with
chalkctl while the Cluster is paused, as
[Rotating with chalkctl as a break-glass](#rotating-with-chalkctl-as-a-break-glass) describes.

### Removing the hook by hand

Removing the annotation is the break-glass for a hook that cannot finish, such as one whose
control planes are all gone:

```sh
kubectl annotate machine <machine> pre-terminate.delete.hook.machine.cluster.x-k8s.io/chalkos-
```

Cluster API then deletes the Machine's infrastructure without either step. A control plane
removed this way stays an etcd member until `chalkctl etcd remove-member <node>` removes it, and
its node is not revoked: its certificates stay valid until they expire, unless
`chalkctl node revoke <node>` revokes it. Removing the hook of a Machine that waits as etcd's
last voter deletes the cluster's last voting etcd member, and the cluster's state with it. The
provider adds no hook to a Machine that is being deleted, so the annotation stays removed.

## Rolling out changes

The control plane replaces each of its Machines that is not up to date, one Machine at a time,
oldest first. The replacement is made from the ChalkosControlPlane's spec as it is now, and the old
Machine leaves through its pre-terminate hook, as [Removing Machines](#removing-machines)
describes.

### When is a control-plane Machine out of date?

A Machine is out of date in three cases:

- Its spec hash differs from the ChalkosControlPlane's. The annotation
  `controlplane.cluster.x-k8s.io/chalkos-spec-hash` on each Machine and its ChalkosConfig holds a
  hash of `spec.version`, `spec.image`, `spec.files` and the infrastructure template's API group,
  kind and name. The files count by their content, so a reordering of keys or a change of spacing
  replaces nothing. Cluster API's infrastructure templates are immutable, so a changed template
  is a template of another name.
- It was created before `spec.rollout.after`, once that time has passed. Setting it to the current
  time replaces every Machine without any other change.
- It carries no hash. Machines made by v0.2.0 of the providers carry none. The control plane
  adopts such a Machine, and stamps the current hash on it, when the Machine's version is
  `spec.version` and its ChalkosConfig's image is `spec.image`; it replaces the others. A change of
  `spec.files` or of the infrastructure template made while v0.2.0 ran cannot be told from the
  Machine, so adoption does not replace it.

Each Machine's `UpToDate` condition says why it is out of date, and `status.upToDateReplicas`
counts the Machines that are up to date. The labels and annotations of `machineTemplate.metadata`
reach the Machines in place, without replacing them. The spec hash annotation and the
pre-terminate hook annotation are left out of that copy, and a key removed from the template stays
on the Machines.

### How does a roll replace a Machine?

`spec.rollout.strategy.rollingUpdate.maxSurge` sets the order of each step:

- `1`, the default, creates the replacement first and deletes the old Machine once the
  replacement joined etcd. The control plane runs one Machine more than `replicas` during the
  step, so the infrastructure needs room for it.
- `0` deletes the old Machine first and creates the replacement once the old one is gone. It
  needs three replicas or more, which the API enforces, because etcd keeps its quorum with one
  member fewer only from three members on. To scale below three, set `maxSurge` back to `1` in
  the same change.

Before either step, the control plane checks the replacement's documents against the target image.
A refusal holds the roll with the reason `InvalidFiles`, so a change that cannot install creates no
Machine and, with `maxSurge: 0`, costs no etcd member.

A step starts only when every Machine joined the cluster, etcd lists one healthy voting member per
Machine, no Machine is being deleted, and no guard holds. The Machine that a step deletes is the
exception, as for a replacement that never joins or went unhealthy: it need not have joined, and
its voting member may be unhealthy while every other member is a healthy voter and etcd has three
members or more. Scaling down takes the Machines that are not up to date first, and among them one
that etcd lists no voting member of, so lowering `replicas` during a roll removes old Machines
before new ones. For a step that creates a Machine, or that deletes one that etcd lists no voting
member of, a Machine whose node does not answer for its status counts as joined while etcd lists
it as a voter. A step that deletes a voter waits for every other Machine to have joined, as the
creation of a Machine after a deletion does, so that etcd is not left a voter short.

### Which changes does the control plane refuse?

Guards check the spec before the control plane creates any Machine, for a roll or a scale-up. A
guard that refuses holds every new Machine until the change is reverted:

- `VersionSkew`: `spec.version` is more than one minor newer than one of the Machines, being
  deleted included, of an older minor or of another major, or no Kubernetes version. Upgrade one
  minor at a time.
- `FixedFieldChanged`: the documents a new Machine would get change a field that every node of
  the cluster holds alike, such as the Cluster's domain, as the target image's schema marks it. A
  running cluster keeps these fields. The change can come through `spec.files`, or through the
  Cluster API Cluster's `clusterNetwork` or `controlPlaneEndpoint`, which fill the Cluster
  document's endpoint and ranges. The message names each document, field and value; revert the
  change where it was made.
- `InvalidFiles`: the files, with the fields filled from the Cluster, cannot be made into a
  control-plane Machine's documents, as when they set a field that Cluster API owns; the target
  image refuses a replacement's documents; or `status.observedFiles` cannot be compared with
  them. When the record is unreadable, clear it:

  ```sh
  kubectl patch chalkoscontrolplane <name> -n <namespace> --subresource=status --type=merge \
    -p '{"status":{"observedFiles":null}}'
  ```

  Without a record, the next Machine is created without the fixed-field comparison, and the
  control plane records the documents again once every Machine is up to date.

`status.observedFiles` is what the fixed-field guard compares with: the cluster-wide documents
that the Machines were made from, without Node and Secret documents, with the image's defaults
written out. The control plane records it once a Machine exists and none is out of date or being
deleted. Once it is set, each new Machine, control plane or worker, needs the ChalkosControlPlane's
`spec.image` to be readable, because the image's schema marks the fixed fields. A registry outage
or a control-plane digest pruned from the registry therefore holds scale-ups and rolls until the
image can be read again. A waiting worker reports `Installing` with a message that names the image,
and tries again every 15 seconds.

### What does the RollingOut condition say?

The ChalkosControlPlane reports rolls in the condition `RollingOut`:

| Status | Reason | Meaning |
| --- | --- | --- |
| True | `RollingOut` | The control plane steps through its Machines that are not up to date; the message counts them. |
| True | `WaitingToRollOut` | The next step waits: for a Machine to join, for etcd's health, for a Machine's removal, or to read the image that a change of the files is checked against. The message says which. |
| True | `FixedFieldChanged`, `VersionSkew`, `InvalidFiles` | A guard refuses the change, as [Which changes does the control plane refuse?](#which-changes-does-the-control-plane-refuse) describes. |
| False | `NotRollingOut` | Every Machine is up to date. |

A guard that refuses while every Machine is up to date, as for a change made only through the
Cluster API Cluster, reports on `ScalingUp` with the same reason instead.

### How to recover from a replacement that never joins

A replacement that never joins, such as one whose image does not boot, holds the roll: the next
step waits for its join. Change `spec.version`, `spec.image` or `spec.files` again, either back to
what the other Machines were made from or forward to a fixed spec. The stuck Machine is then out
of date, and among the Machines that are not up to date the control plane first deletes one that
etcd's member list, taken through the other Machines, shows no voting member of: no member under
its name or at its peer URL, or only a learner. Its removal takes no voter from etcd, and the
check of etcd's members guards the quorum as for any step. A Machine that does not answer but
that etcd lists as a voter is no such Machine: the roll treats it as any other. After a revert,
that ends the roll. After a fix forward, the roll goes on over the other Machines. With
`maxSurge: 0`, the control plane then creates the Machine it is short of from the current spec.

The same holds for a change made while a surge Machine is still joining and not yet a voter: that
Machine is then out of date too, and it goes first instead of joining. An up-to-date Machine that
is joining is never deleted this way, so a roll without a further change still waits for its join.

A replacement that joined etcd and then went unhealthy holds the roll as well: a step waits for
one healthy voting member per Machine. Revert the change, and the replacement is again the only
Machine out of date. The control plane then deletes it, as Cluster API's own control plane does,
when every other Machine's member is a healthy voter and those voters are a quorum of etcd's
members as they are. That takes three members or more: of two members, one unhealthy, the healthy
one is no quorum, and etcd could not commit the removal. The replacement's hook has a healthy
control plane remove its member when its node does not leave etcd itself.

After a fix forward, the control plane picks the oldest old Machine instead, which waits for
etcd's health: delete the unhealthy replacement by hand, and its hook removes its member the same
way. A one-replica control plane whose replacement went unhealthy has lost etcd's quorum, and no
removal commits, by the control plane or by hand, until that member is healthy again.

### What happens to the workers?

The bootstrap provider holds a worker that is not installed yet, and reports why in its
ChalkosConfig's `Ready` and `Installed` conditions:

- `WaitingForControlPlaneUpgrade`: the worker's version is of a newer minor than the control
  plane's oldest Machine, because a kubelet never runs a newer minor than its API server. The
  ChalkosControlPlane's `status.versions` includes the Machines being deleted, so a worker scaled
  up during a minor upgrade waits until the last old control plane is gone.
- `FixedFieldChanged`: the documents the worker would get change a fixed field against
  `status.observedFiles`. The worker installs once the change is reverted.
- `ObservedFilesInvalid`: `status.observedFiles` cannot be compared with the cluster-wide
  documents, for which the control plane holds its own Machines with `InvalidFiles`. Clear the
  record as above.
- `ConfigRefused`: the cluster-wide documents cannot be made, as when the files set a field that
  Cluster API owns.

A worker more than three minors older than the control plane installs, and its ChalkosConfig's
`VersionSkew` condition turns `True` as a warning: Kubernetes does not support that skew.

Installed workers keep the documents they were installed with, and the providers never change
them. A change of the ChalkosControlPlane's files does not roll the workers; change the
MachineDeployment's template, or set its `spec.rollout.after`, to replace them.

## Remediating control planes

A MachineHealthCheck that selects the control-plane Machines leaves a Machine that fails its
checks to the ChalkosControlPlane: it sets the Machine's `HealthCheckSucceeded` and
`OwnerRemediated` to `False`. The control plane then replaces the Machine as Cluster API's own
control plane does. It deletes the Machine, and the pre-terminate hook takes the node out of etcd
and revokes it, through a healthy peer when the node does not answer. Once the member is gone, the
control plane creates the replacement.

When the Machine's member leads etcd, chalkd first hands the leadership to the control plane that
Cluster API's own control plane would pick. The candidates are the other Machines that are not
being deleted and have a Node. The control plane ranks them in this order: `EtcdMemberHealthy`
is `True`, then `HealthCheckSucceeded` is `True`, then `UpToDate` is `True`, then the newest.
Without a candidate, or when the one named is no healthy voter, chalkd picks the first healthy
voter by name. The hand-off is best effort: a removal goes on when it fails.

This MachineHealthCheck remediates a control plane whose Node stops reporting, or whose etcd
member is not healthy, for five minutes:

```yaml
apiVersion: cluster.x-k8s.io/v1beta2
kind: MachineHealthCheck
metadata:
  name: lab-control-plane
  namespace: default
spec:
  clusterName: lab
  selector:
    matchLabels:
      cluster.x-k8s.io/control-plane-name: lab
  checks:
    nodeStartupTimeoutSeconds: 1800
    unhealthyNodeConditions:
    - type: Ready
      status: Unknown
      timeoutSeconds: 900
    unhealthyMachineConditions:
    - type: EtcdMemberHealthy
      status: "False"
      timeoutSeconds: 600
```

Keep `nodeStartupTimeoutSeconds` and the timeout of `EtcdMemberHealthy` longer than a Machine takes
to install and join: a new Machine's `EtcdMemberHealthy` is `False` from its install until its
member is a voter, and a shorter timeout remediates new Machines before they join.

### Which Machine goes, and when

The control plane remediates one Machine at a time. Among the Machines left to it, it picks one
with the annotation `cluster.x-k8s.io/remediate-machine` first. Next comes one without a Node,
then one whose `EtcdMemberHealthy`, `EtcdPodHealthy`, `APIServerPodHealthy`,
`ControllerManagerPodHealthy` or `SchedulerPodHealthy` is not `True`, compared in that order.
Among equals, the oldest goes first. The Machine's `OwnerRemediated` condition says why it waits:

| Reason | Meaning |
| --- | --- |
| `RemediationDeferred` | Another remediation waits for its replacement, a Machine is being deleted or joins, etcd's members cannot be listed, or `retryPeriodSeconds` has not passed. Or no replacement can be made: a guard holds (`VersionSkew`, `FixedFieldChanged`, `InvalidFiles`), or the image refuses the replacement's documents. The message says which. |
| `CannotBeRemediated` | The control plane has one Machine, no other Machine has healthy kube-apiserver, kube-controller-manager, kube-scheduler and etcd pods, removing the Machine would leave etcd without a healthy quorum, or `maxRetry` is reached. |
| `MachineDeleting` | The control plane deleted the Machine to replace it. |
| `InternalError` | The deletion failed; the manager's log has the error. |

The control plane never remediates the only Machine of an initialized control plane, since its
replacement would have no etcd to join: scale it to three replicas. Before the control plane is
initialized, a single Machine that does not come up is replaced without the checks of the other
Machines and of etcd, since it holds no cluster yet. With more Machines, every check applies, as
they may hold etcd's data.

A Machine that the MachineHealthCheck finds healthy again (`HealthCheckSucceeded` `True`) loses
its `OwnerRemediated` condition. The ChalkosControlPlane's `Remediating` condition is `True`
with the reason `Remediating` while it has Machines to remediate, and its message sums up their
`OwnerRemediated`. Otherwise it is `False` with the reason `NotRemediating`, and the message names
the unhealthy Machines left to someone else.

### Retries

`spec.remediation` limits retries:

```yaml
spec:
  remediation:
    maxRetry: 3
    retryPeriodSeconds: 600
    minHealthyPeriodSeconds: 3600
```

The control plane records a remediation in the annotation
`controlplane.cluster.x-k8s.io/remediation-in-progress` on the ChalkosControlPlane until the
replacement exists. The replacement then carries the record in
`controlplane.cluster.x-k8s.io/remediation-for`. Both hold the remediated Machine, the time and
the retry count, as JSON. When the replacement turns unhealthy within `minHealthyPeriodSeconds`
(an hour by default) of that remediation, its remediation counts as a retry. A retry waits
`retryPeriodSeconds` (no wait by default) after the last remediation, and stops at `maxRetry` (no
limit by default). A Machine at the limit is remediated once it turns unhealthy later than
`minHealthyPeriodSeconds` after the last remediation. A Machine that is not up to date starts a
new sequence, as does one whose record cannot be read. `status.lastRemediation` shows the last
remediation's Machine, time and retry count: the one in progress, or else the latest that a
Machine records.

### Health conditions

The control plane sets these conditions on each control-plane Machine, under the names Cluster
API's own control plane uses, so a MachineHealthCheck written for it works unchanged:

| Condition | From | Reasons |
| --- | --- | --- |
| `EtcdMemberHealthy` | etcd's members, as the first control plane that answers lists them | `Healthy`; `NotHealthy`: no member, a learner, or a member that does not answer; `InspectionFailed`: the Machine is not installed, or no control plane lists the members; `Deleting` |
| `APIServerPodHealthy`, `ControllerManagerPodHealthy`, `SchedulerPodHealthy`, `EtcdPodHealthy` | the node's static pods, as chalkd reports them | `Running`: the pod is Ready; `Provisioning`: the pod is not Ready, or the node has not bootstrapped or joined the cluster; `DoesNotExist`: no mirror pod; `InspectionFailed`: the Machine is not installed, the node does not answer, its Node's `Ready` is `Unknown`, or it reports no such pod; `Deleting` |

A Ready pod reads as `Running` even while it runs another image than the node's config names, as
with Cluster API's own control plane; a roll replaces such a Machine. A Machine being deleted
reports `False` with the reason `Deleting` on all five. Before the control plane is initialized,
all five are `Unknown`.

The control plane reads the health on every pass, and once a minute when nothing else reconciles
it. Each read of a node's status, and each listing of etcd's members through a node, gives up
after 15 seconds, so a node that does not answer delays a pass by that much at most.

Each control-plane Machine carries these five conditions as `spec.readinessGates`, so its `Ready`
condition includes them, as with Cluster API's own control plane. A new Machine has the gates from
the start. A Machine made before the control plane set them gets each gate once the control plane
has inspected its condition, that is, once the condition is set with a reason other than
`InspectionFailed`, so its `Ready` does not turn `False` for a condition that is not reported.
A gate, once added, stays.

This release expects its control-plane nodes to run chalkos v0.12.0 images or newer. chalkd on
older images reports no static pods, so the four pod conditions of their Machines stay `Unknown`
with the reason `InspectionFailed` and `ControlPlaneComponentsHealthy` is not `True`. Until those
Machines are rolled to a newer `spec.image`:

- An existing Machine on an older image keeps its `Ready`, since it gets no gate for a pod
  condition that was never inspected. It does get the `EtcdMemberHealthy` gate.
- A new Machine on an older image has all five gates from the start, so it never turns `Ready`.
- No other Machine counts as having healthy control-plane components, so remediation refuses with
  `CannotBeRemediated`.

The ChalkosControlPlane sums them up in two conditions:

- `EtcdClusterHealthy` sums up the Machines' `EtcdMemberHealthy`. It is also `False` while etcd
  has a member whose name is no Machine's, a member without a name included.
- `ControlPlaneComponentsHealthy` sums up the four pod conditions.

Both follow Cluster API's own control plane. A `False` condition on any Machine, a Machine being
deleted or a joining learner included, makes them `False`. An `Unknown` one makes them `Unknown`
once the Machine has a provider ID. The message groups the Machines by what their conditions say.
The reasons are `Healthy`, `NotHealthy` and `HealthUnknown`, and `InspectionFailed` before the
control plane is initialized or while the Cluster has no `controlPlaneEndpoint`.

Three of Cluster API's own health checks have no counterpart:

- etcd's alarms, such as `NOSPACE`: chalkd does not report them, so `EtcdMemberHealthy` says only
  whether the member answers.
- `NodeKubeadmLabelsAndTaintsSet`: chalkos does not use kubeadm, and the control plane does not
  set this condition.
- The reason `Failed` of the pod conditions: chalkd reports whether a pod is Ready, not whether it
  failed, so a pod that crashes reads as `Provisioning`.

### etcd members without a Machine

The control plane removes an etcd member that no Machine owns: one whose name is no Machine's and
whose peer URL is none of a Machine's address. Such a member is left behind when someone removes a
hook by hand or a node is lost. A node joined to etcd by hand, outside Cluster API, is such a
member too, and is removed. The control plane removes it through a healthy control plane once it
is initialized, every Machine has joined, no Machine is being created or deleted, and the members
left are one healthy voter per Machine and a quorum of etcd's members. It removes one member per
pass and records the event `EtcdMemberRemoved`. It never removes a member without a name, which
is a learner that has not started and may belong to a Machine that joins.

## Rotating CAs and keys

A rotation replaces one of the cluster's CAs or keys on every node, one phase at a time while the
cluster runs. `spec.rotations` lists the rotations to run, each of one kind:

| Kind | What it replaces |
| --- | --- |
| `os-ca` | The OS CA, which issues the admin client certificates and the node CA. The node CA is replaced with it. |
| `node-ca` | The node CA, which issues the certificates chalkd presents on each node. |
| `kubernetes-ca` | The Kubernetes, front-proxy, etcd and kubelet serving CAs. |
| `service-account-key` | The key that signs service-account tokens. |
| `encryption-key` | The key the API server encrypts Secrets in etcd with. |

The control plane runs the rotations one at a time, in list order. Each runs through every
installed Machine of the Cluster, workers included, in four phases: accept makes every node trust
the new value besides the old one, switch issues or signs with the new value, refresh issues again
what the old value issued, and finish removes the old value. The control plane takes one step of a
rotation per reconcile, and each call to a node gives up after five minutes, so a rotation never
blocks scaling, rolls or remediation for longer than that. This entry rotates the Kubernetes CAs
and stops at their first pause:

```yaml
spec:
  rotations:
  - id: kubernetes-ca-2026
    kind: kubernetes-ca
    proceed: accept
```

The cluster's secrets live in the Secret `<cluster>-chalkos-secrets`, as
[Security model](#security-model) describes; each step of a rotation writes it.
[Kubernetes certificates](https://github.com/trevex/chalkos/blob/main/docs/how-it-works/kubernetes/certificates.md)
in the chalkos docs explains what each phase changes on the nodes.

### Pauses and proceed

A rotation pauses where people outside the cluster must act before it goes on, and `proceed`
decides which pauses it passes:

| Kind | Pauses after | What to do at the pause |
| --- | --- | --- |
| `os-ca` | accept | Issue client files with chalkctl; they trust both OS CAs, so they keep working through the switch. |
| `os-ca` | refresh | Build the images and the installer media again with the new OS CA, and point `spec.image` and the ChalkosConfigTemplates at them. |
| `kubernetes-ca` | accept | Issue kubeconfigs again, and restart the workloads that read the Kubernetes CAs only when they start, so they trust the new CAs before the servers present certificates of them. |
| `kubernetes-ca` | refresh | Check that clients reach the API server; the finish removes the old CAs. |
| `service-account-key` | refresh | Let the workloads pick up tokens of the new key, and recreate the Secrets of type `kubernetes.io/service-account-token` that the pause names, since nothing signs them again. |
| `encryption-key` | refresh | Nothing is required; the finish removes the old key once etcd holds no object encrypted with it. |
| `node-ca` | none | The rotation runs to its end. |

`proceed` takes three values: `accept` stops at the first pause, `switch` passes the pause after
accept and stops after refresh, and `finish` passes every pause. It defaults to `accept` and can
only be raised; the API refuses an update that lowers it or changes an entry's `kind`, because a
passed pause stays passed. To go on from a pause, raise the entry's `proceed`.

The `Rotating` condition says what the rotation does or waits for:

| Reason | Status | Message |
| --- | --- | --- |
| `Rotating` | `True` | The rotation's phase, or the error of its last step, which runs again 15 seconds later. Also a rotation the control plane did not begin, as below. |
| `WaitingForProceed` | `True` | The phase the rotation paused after, the `proceed` that goes on, and what to do. |
| `WaitingForNodes` | `True` | The node that has not confirmed the phase and what it waits for, or else a Machine being deleted, an install that runs, or an installed Machine without an `InternalIP`. |
| `WaitingForGuard` | `True` | Why the finish waits, and until when. |
| `NotRotating` | `False` | No rotation runs; for a rotation waiting to begin, what it waits for. |
| `InternalError` | `Unknown` | The step could not run, as when a Machine's documents could not be built. |

Two kinds wait before their finish whatever `proceed` says. The service-account key's finish
waits for the cluster's token lifetime after its switch, plus a minute for clock skew: the
`serviceAccount.maxTokenExpirationSeconds` of the Cluster document in `spec.files`, one hour by
default. Since chalkos v0.14.0, the API server issues no token that lives longer and runs with
`--service-account-extend-token-expiration=false`, so every token the old key signed has expired
by then. The finish reads the lifetime from `spec.files` as it is when the finish runs, so change
it before or after a rotation of the service-account key, not during one: tokens issued under a
higher lifetime stay valid up to it, and a lowered value would end the wait before they expire.
An API server of an older release extended the tokens of projected volumes to a year: for the
first rotation of the service-account key after an upgrade from such a release, wait until the
pods have renewed those tokens before raising `proceed` to `finish`. The encryption key's finish
waits until etcd holds no object encrypted with the old key.

### What the control plane records

`status.rotation` is the rotation that runs: its `id`, `kind`, `phase`, whether every node
`applied` the phase, what it is `waitingFor`, `startedAt`, and its `source`, `spec` or `policy`.
`status.rotations` lists the last 16 rotations the control plane finished, the newest last, each
with its `id`, `kind`, `source` and `finishedAt`.

Both mirror a record in the annotation `controlplane.cluster.x-k8s.io/chalkos-rotations` of the
secrets Secret. The control plane writes the record in the same update of the Secret as a
rotation's begin and end, so the record and the secrets always agree, and the record moves with
the Secret under `clusterctl move` and comes back with it from a backup. A rotation whose id the
record lists as finished never runs again. Finished entries may therefore stay in
`spec.rotations`, as a GitOps repository keeps them. Ids beginning with `auto-` belong to the
rotation policy, and the API refuses them in `spec.rotations`. Keep the annotation when editing
the Secret by hand: without it, the control plane runs the finished rotations of the list again.

Run `clusterctl move` between rotations, or while a rotation waits at a pause
(`WaitingForProceed`). The secrets Secret records each saved step, and the control plane of the
target management cluster goes on from there.

### Machines during a rotation

Machines are created, replaced and deleted while a rotation runs. A new Machine installs with the
trust of the current phase, and the rotation's next step brings its node up to everything the
rotation established before the phase counts as applied. A rotation step waits while a
control-plane Machine is being deleted or an install runs, and never shares a reconcile with the
creation or deletion of a Machine.

No node installs from the secrets of before a phase change. Right before an install, the bootstrap
provider reports it running in the ChalkosConfig's `Installed` condition (`InstallRunning`). It
then sets the annotation `bootstrap.cluster.x-k8s.io/chalkos-install` on the secrets Secret, on
condition that the Secret has not changed since it read the secrets, and builds the install again
when it has. The annotation moves the Secret's resourceVersion. A rotation step that listed the
Machines before the install began therefore fails with a conflict before it saves anything, and
the next step sees the install and waits for it.

A Machine whose node does not answer holds the rotation, named under `WaitingForNodes`. A
MachineHealthCheck may replace it, and the replacement joins the rotation.

Removing an entry from `spec.rotations` does not stop its rotation, since a rotation cannot be
undone once it began. The rotation goes on to its next pause and waits there, and the `Rotating`
message says that its entry is gone. Add the entry again to raise `proceed`.

From the switch of an OS CA rotation on, the secrets issue client certificates with the new OS CA,
so the bootstrap provider refuses images built with the old one, with the reason `ImageRefused`.
A Machine created then waits until its image is built again with the new OS CA, as at the pause
after refresh.

### The kubeconfig Secret

The control plane issues the kubeconfig Secret `<cluster>-kubeconfig` again in the reconcile that
saves each phase of a rotation of the Kubernetes CAs, so it always trusts the CA the API server
presents. Other kubeconfigs issued during the rotation trust the old CA besides the new one until
they are issued again; the event `RotationFinished` says so at the end of the rotation.

### Expiring CAs and the rotation policy

`status.certificates` lists when each CA of the cluster's secrets expires: the OS CA, the node CA,
then the Kubernetes, front-proxy, etcd and kubelet serving CAs. The condition
`CertificatesExpiring` turns `True` a year before a CA expires, 18 months before for the node CA,
and its message names each such CA, its date and the rotation that replaces it.

`spec.rotationPolicy.rotateBeforeSeconds`, between a day and three years, starts a rotation of a
CA that expires within that time, while no rotation runs and no entry of `spec.rotations` waits.
The rotation's id is `auto-<kind>-<YYYYMMDD>`, the date it began, and it runs with
`proceed: finish`. When two CAs are due, the one that expires first goes first. Unset, which is
the default, no rotation starts by itself. A ChalkosControlPlaneTemplate carries
`rotationPolicy`, so every cluster of a ClusterClass can have the same policy.

A rotation the policy starts skips the pauses in which people issue client files, images and
kubeconfigs and restart their workloads. Clients that trust only the old CA stop working at its
finish. Use the policy only where nothing outside the cluster holds the CAs, or watch
`CertificatesExpiring` and rotate through `spec.rotations` instead.

### Node certificates

Each node's chalkd serves a node certificate that the node CA issues for a year. A control plane
signs its own new one once two thirds of that year have passed. A worker's chalkd would ask a
control plane's chalkd for one through the cluster's endpoint, on chalkd's port 50000, and many
load balancers forward only the API server's port: CAPK's Service, for one, forwards only 6443.

The control plane therefore renews the workers' node certificates itself. It holds the node CA
and reaches every node's chalkd directly. Every hour, and when a worker's certificate falls due,
it reads each installed worker's certificate expiry from chalkd's status. A worker whose
certificate has less than a third of a year and one day left gets a new one from the node CA, a
day before its chalkd would ask for one itself. The control plane delivers it to the worker's
chalkd, as `chalkctl node renew` does, and the event `NodeCertificateRenewed` names it. The
control plane does not renew:

- a control plane's certificate, which the node renews itself;
- a worker the control planes list as revoked, or whose revocation the cluster's secrets record
  as not refreshed, and no worker while no control plane says which nodes are revoked;
- any certificate while a rotation of the OS CA or the node CA runs, whose refresh issues every
  node a certificate of the new node CA;
- a certificate that a new one would not outlast because the node CA expires first. The
  condition `NodeCertificatesRenewed` stays `True` and its message names such workers and says
  to rotate the node CA; the event `NodeCertificateNotRenewable` reports each worker once.

A worker that does not answer is logged and read again at the next check; a MachineHealthCheck
watches its health. This includes a node that answers in maintenance mode or as another node,
unless its certificate fails verification. When a worker refuses, or its certificate cannot be
renewed, the condition `NodeCertificatesRenewed` turns `False` with the reason `RenewalFailed`.
Its message names each such worker and why, and the event `NodeCertificateRenewalFailed` says
the same. The control plane tries again five minutes later, and a failure holds no other step. A
worker whose certificate expired no longer verifies, and the message names `chalkctl node renew`
for it.

### Rotating with chalkctl as a break-glass

`chalkctl rotate` can still rotate a cluster the providers manage, for when the control plane
cannot. Two writers of the secrets would undo each other's steps, so stop the providers first:

1. Pause the Cluster with `spec.paused: true`. Both providers and Cluster API's own controllers
   then start no new reconcile, but a reconcile that already runs, such as an install or a
   rotation step, goes on to its end.
2. Wait until the ChalkosControlPlane and every ChalkosConfig of the Cluster report the condition
   `Paused` as `True`. Reconciles of one object run one at a time, and the reconcile that sets
   `Paused` comes after the last one, so no install or rotation step runs from then on. The wait
   lasts at most as long as an install can take, 30 minutes by default, or a rotation step:

   ```sh
   kubectl wait chalkoscontrolplane/<control-plane> -n <namespace> --for=condition=Paused --timeout=35m
   kubectl wait chalkosconfig -n <namespace> -l cluster.x-k8s.io/cluster-name=<cluster> \
     --for=condition=Paused --timeout=35m
   ```

3. Export the secrets:
   `kubectl get secret <cluster>-chalkos-secrets -o jsonpath='{.data.secrets\.json}' | base64 -d > secrets.json`.
4. Run `chalkctl rotate` with `--secrets=secrets.json` to the end of the rotation, or to where it
   should stop.
5. Write the file back without touching the Secret's labels and annotations:
   `kubectl patch secret <cluster>-chalkos-secrets --type merge -p "{\"data\":{\"secrets.json\":\"$(base64 -w0 secrets.json)\"}}"`.
6. Unpause the Cluster.

A rotation that the control plane began and chalkctl finished is recorded as finished. A rotation
that chalkctl began and left running is reported under `Rotating` as one the control plane did not
begin, and the control plane never steps it; pause the Cluster again and finish it with chalkctl.

## Install

Each release publishes both managers' images to the GitHub Container Registry, as
`ghcr.io/trevex/cluster-api-provider-chalkos-bootstrap` and
`ghcr.io/trevex/cluster-api-provider-chalkos-controlplane`. The GitHub release holds the files
clusterctl installs the providers from: `bootstrap-components.yaml` and
`control-plane-components.yaml`, which name the images by digest, and `metadata.yaml`. clusterctl
does not list the chalkos providers itself, so add them to its configuration,
`~/.config/cluster-api/clusterctl.yaml`:

```yaml
providers:
- name: chalkos
  type: BootstrapProvider
  url: https://github.com/trevex/cluster-api-provider-chalkos/releases/latest/bootstrap-components.yaml
- name: chalkos
  type: ControlPlaneProvider
  url: https://github.com/trevex/cluster-api-provider-chalkos/releases/latest/control-plane-components.yaml
```

The URLs take the form clusterctl expects of a GitHub repository, without the `download/` of a
browser's link. The lab passes the same entries to clusterctl as
[`lab/clusterctl.yaml`](lab/clusterctl.yaml). Then install both providers of the same release with
an infrastructure provider:

<!-- x-release-please-start-version -->
```sh
clusterctl init \
  --bootstrap chalkos:v0.5.0 \
  --control-plane chalkos:v0.5.0 \
  --infrastructure <provider>
```
<!-- x-release-please-end -->

The release workflow signs each image and each file of a release with cosign, keylessly as the
workflow itself, and attests their provenance with GitHub. To check a release's components files
before you install it, download them with their signatures and verify both:

<!-- x-release-please-start-version -->
```sh
gh release download v0.5.0 --repo trevex/cluster-api-provider-chalkos \
  --pattern '*-components.yaml*' --pattern SHA256SUMS
for file in bootstrap-components.yaml control-plane-components.yaml; do
  cosign verify-blob "$file" --bundle "$file.sigstore.json" \
    --certificate-identity https://github.com/trevex/cluster-api-provider-chalkos/.github/workflows/release.yml@refs/heads/main \
    --certificate-oidc-issuer https://token.actions.githubusercontent.com
  gh attestation verify "$file" --repo trevex/cluster-api-provider-chalkos
done
sha256sum --check --ignore-missing SHA256SUMS
```
<!-- x-release-please-end -->

Each components file names its manager's image as `repository:tag@sha256:<digest>`, and the
release notes list both. Verify an image by that digest:

```sh
cosign verify ghcr.io/trevex/cluster-api-provider-chalkos-bootstrap@sha256:<digest> \
  --certificate-identity https://github.com/trevex/cluster-api-provider-chalkos/.github/workflows/release.yml@refs/heads/main \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
gh attestation verify oci://ghcr.io/trevex/cluster-api-provider-chalkos-bootstrap@sha256:<digest> \
  --repo trevex/cluster-api-provider-chalkos
```

Each image also carries an SPDX SBOM, as a release asset `<image>.spdx.json` and as cosign and
GitHub attestations on its digest; the release notes show how to fetch it.

## Quick start

The lab in [`lab/`](lab/) runs a kind management cluster with Cluster API, CAPK, KubeVirt, CDI
and both providers, and creates the workload cluster `lab` of chalkos VMs on it. It builds
nothing: the VMs boot chalkos's released images from `ghcr.io`, and the providers are the latest
release. It needs Nix with flakes, Docker and internet access. The two VMs take 5 GiB of memory on
top of the kind cluster. With `/dev/kvm` the VMs run hardware-accelerated; without it, KubeVirt
emulates them. All state lives in `.lab/` of the repository.

From the devshell (`nix develop`), create the lab and the workload cluster, then look at it:

```sh
just -f lab/justfile up
just -f lab/justfile describe
just -f lab/justfile kt get nodes
```

`up` runs four recipes in order. `create` starts the kind cluster. `kubevirt` installs KubeVirt
and CDI. `providers` installs the chalkos providers of the release that `provider_version` in
[`lab/justfile`](lab/justfile) names, with Cluster API, cert-manager and CAPK, from the GitHub
release that [`lab/clusterctl.yaml`](lab/clusterctl.yaml) points clusterctl at. `cluster` creates
the workload cluster from [`lab/cluster.yaml.tmpl`](lab/cluster.yaml.tmpl). `describe` shows its
state, and `kt` runs kubectl against it. `just -f lab/justfile destroy` deletes the kind cluster
with the workload cluster.

The VMs boot `ghcr.io/trevex/chalkos/kubernetes-<minor>-kvm` of the chalkos release that `go.mod`
requires, for the Kubernetes minor that `kubernetes_minor` in the justfile names. CDI imports each
VM's disk from its containerDisk, `ghcr.io/trevex/chalkos/kubernetes-<minor>-kvm-disk`, and the
providers install the nodes in place from the image itself. `cluster` resolves both tags to
digests, and sets the cluster's Kubernetes version to the one the image carries.

To run the providers of your checkout instead, run `providers-local` in place of `providers`. It
builds both managers' images, loads them into the kind node and installs them from a local
clusterctl repository; on a lab whose providers run already, it rolls them out to the new images:

```sh
just -f lab/justfile create kubevirt providers-local cluster
```

The lab installs the Cluster API core release that `go.mod` builds the providers against. The
devshell's `clusterctl` runs `go tool clusterctl`, a tool that `go.mod` names, so it is of the same
release. It works only from inside the repository. `go.mod` depends on Cluster API v1.15.0-rc.0
for now and moves to v1.15.0 once that release is out.

## Security model

The providers never pass a node's configuration through the infrastructure provider. Every
Machine's bootstrap data Secret holds a fixed marker, which the infrastructure provider passes to
the machine as user data. The configuration, the node's certificates and the keys it needs reach
the machine over chalkd's API, in the install call the bootstrap provider makes.

A machine in maintenance mode presents a self-signed certificate that nothing can verify in
advance. The bootstrap provider trusts it on first use: it reads the certificate's fingerprint over
an unverified connection, then connects again pinned to that fingerprint, so the install goes to
that certificate alone. Each new fingerprint is recorded, with the time it was seen, in the
ChalkosConfig's `status.maintenanceFingerprints`, which keeps the last 10. Compare them with
fingerprints obtained from the machines out of band to check after the fact that no install went to
another host. Once installed, a node presents a certificate that the cluster's node CA issued, and
the providers verify it. The control plane renews the workers' certificates over that verified
connection, as [Node certificates](#node-certificates) describes, so the cluster's endpoint
needs to forward only the API server's port, not chalkd's.

An image can carry the cluster's OS CA, set when the image is built. A machine that boots such an
image accepts only clients whose certificates that OS CA issued, also in maintenance mode, so no
other party can install it. Before an install, the bootstrap provider checks the image's OS CA
against the cluster's secrets and reports `ImageRefused` when they differ. An image without an OS
CA, such as the lab's, accepts any client in maintenance mode and suits a private network only.

The cluster's secrets live in plaintext in the Secret `<cluster>-chalkos-secrets` next to the
Cluster, under the key `secrets.json`. It holds every CA and private key of the cluster, among them
the OS CA, the node CA, the Kubernetes, front-proxy and etcd CAs, the service-account key and the
encryption key. Anyone who can read it controls the cluster, so restrict read access to Secrets in
the Cluster's namespace and encrypt Secrets at rest in the management cluster.

The control-plane provider generates this Secret once the Cluster has a control-plane endpoint, if
none exists. It sets the ChalkosControlPlane as the Secret's owner, so the Secret is deleted with
the ChalkosControlPlane, and labels it for `clusterctl move`. A Secret that exists already is kept
as it is. To install images that carry an OS CA, create the Secret before the Cluster from the
`secrets.json` that `chalkctl gen secrets --plaintext` writes, of type `cluster.x-k8s.io/secret`
and with the labels
`cluster.x-k8s.io/cluster-name: <cluster>` and `clusterctl.cluster.x-k8s.io/move: ""`, and build
the images with the `secrets.pub.json` written beside it.

The kubeconfig Secret `<cluster>-kubeconfig` holds an admin kubeconfig whose client certificate
the cluster's Kubernetes CA issues. The certificate is valid for `spec.kubeconfig.ttlSeconds`, one
day by default, and is issued again after two thirds of that time and with each phase of a
rotation of the Kubernetes CAs.

The control-plane manager is the only writer of a cluster's secrets during a rotation, so run one
active manager per management cluster: with more than one replica, keep leader election on, as the
released manifests do with `--leader-elect`. Two managers that write one cluster's secrets are not
supported.

Both managers read and create Secrets. The control-plane manager also updates them, and the
bootstrap manager patches the annotation `bootstrap.cluster.x-k8s.io/chalkos-install` on the
secrets Secret. Their ClusterRoles grant this in every namespace. `--namespace` limits the objects
a manager reconciles to one namespace, but not what its ClusterRole grants.

## Building a local provider repository

clusterctl installs providers from a provider repository: a versioned set of `metadata.yaml` and
components files, addressed either on GitHub or on the local filesystem. `make local-repo` builds
this repository on the local filesystem, so a management cluster can run both providers without a
release:

<!-- x-release-please-start-version -->
```sh
make local-repo REGISTRY=localhost:5001 IMG_TAG=dev VERSION=v0.5.0
```
<!-- x-release-please-end -->

This builds the bootstrap and control-plane manager images, pushes them to `REGISTRY`, and lays
out `out/repo/bootstrap-chalkos/$(VERSION)` and `out/repo/control-plane-chalkos/$(VERSION)`, each
with a components file and a copy of `metadata.yaml`. It also writes `out/clusterctl.yaml`, a
clusterctl configuration file with `providers:` entries pointing at those components files by
absolute path. `REGISTRY` and `IMG_TAG` default to `localhost:5001` and `dev`, and `VERSION` to
the latest release's version; the registry must be reachable both from the machine running
`make`, to push the images, and from the management cluster, to pull them.

`make local-repo-manifests` runs the same layout step without building or pushing images. It
produces the same `out/repo` and `out/clusterctl.yaml`, with the managers pointing at images that
may not exist yet in the registry, which is enough to check the generated manifests without
Docker.

`clusterctl init` reads `out/clusterctl.yaml` through its `--config` flag, which adds the chalkos
providers to clusterctl's built-in provider list rather than replacing it. Pointed at a management
cluster that can reach `REGISTRY`, and paired with an infrastructure provider such as CAPK, this
installs every provider the [lab](lab/) needs:

```sh
clusterctl init \
  --config out/clusterctl.yaml \
  --bootstrap chalkos \
  --control-plane chalkos \
  --infrastructure kubevirt
```

## End-to-end test

`make e2e` runs the lab's scenario against a running lab: it creates the workload cluster `lab`
of one control plane and one worker, waits for the control plane to become available and both
nodes to become Ready, and checks the providers' statuses and the kubeconfig's certificate. It
then scales the MachineDeployment to two workers and back to one, and checks that every Machine
carries its hook and that the removed worker's Node is gone and its node revoked: the control
plane lists it among the revoked nodes in its Kubernetes status, which the test reads from chalkd
through a NodePort Service on the kind node. This step takes a few minutes more and a third VM,
of 2 GiB. It then rotates the Kubernetes CAs with `proceed: accept`. At the pause after the accept
phase it scales the workers to two, waits for the new worker to be Ready, and raises `proceed` to
`finish`. Once the rotation finished, the secrets must hold the new CAs alone, the
three nodes must be Ready through the kubeconfig Secret, which trusts the new Kubernetes CA alone,
and the worker that joined during the rotation must trust it alone too. Last, the test deletes the
cluster and waits until its Machines and VMs are gone. A run takes about 12 minutes on the lab. It
skips unless the lab runs.
The test is for the providers of the checkout, so start the lab with `providers-local`:

```sh
just -f lab/justfile create kubevirt providers-local
make e2e
just -f lab/justfile destroy
```

A run that stops early still deletes the cluster, after it logged the cluster's state on failure.
`E2E_KEEP=1 make e2e` keeps the cluster of such a run to look at.

`make e2e-ha` tests control-plane scaling, a rotation, remediation and rolls on the same lab, in
about 45 minutes. It creates the
cluster `lab`, scales the ChalkosControlPlane to three replicas and waits until all four nodes are
Ready and etcd lists three healthy voting members. It changes the Cluster document's domain and
checks that the control plane refuses the change with `FixedFieldChanged` against the released
image's schema and creates no Machine, then reverts it.

It scales the workers to zero and rotates the OS CA with `proceed: accept`. The rotation must
pause after its accept phase, with every node trusting both OS CAs and nothing switched yet. The
test then raises `proceed` to `finish` and waits for the end, after which the secrets hold the new
OS CA alone, every control plane trusts it alone, etcd lists the three members healthy and the
control plane is available.

It applies a MachineHealthCheck that watches `EtcdMemberHealthy`, and stops the VM of the oldest control plane by setting its `runStrategy` to `Halted`. It then waits
until `EtcdMemberHealthy` turns `False` on that Machine and the control plane deletes it. etcd
must lose the Machine's member, which only a peer can remove while the node is down. Its Node must
be gone and revoked, and a replacement must join that records the remediation, carries the
readiness gates and reports all five health conditions `True`. The test deletes the
MachineHealthCheck before the rolls.

It then sets `spec.rollout.after` twice, first with `maxSurge: 1` and then with `maxSurge: 0`.
Each roll must replace the three control planes oldest first, with never more than four Machines,
or three with `maxSurge: 0`, and at least two healthy etcd voters. It then scales the control
plane back to one and checks that the provider removes the oldest control plane first and then the
next one. For each removed control plane, the test checks that its Node is gone and that a
remaining control plane lists it among the revoked nodes. Last, it checks that etcd has one member
and that the remaining Node carries `node-role.kubernetes.io/control-plane`. At its peak, while a
roll surges, the test runs four control planes of 3 GiB, about 12 GiB for the VMs and 14 GiB with
the lab, so pull requests do not run it; the nightly run does.

CI runs `make e2e` for a pull request with the label `e2e`, and `make e2e` and `make e2e-ha`
every night on `main`, each on a runner of its own. A failed run uploads the test's output, the
cluster's state and the kind node's logs as the artifact `e2e-logs` or `e2e-ha-logs`.

## Contributing and security

[CONTRIBUTING.md](CONTRIBUTING.md) describes the development setup, the tests and the rules for
commits and pull requests. Report a vulnerability privately, as [SECURITY.md](SECURITY.md)
describes.
