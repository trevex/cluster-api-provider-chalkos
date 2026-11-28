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
	"fmt"
	"slices"

	"connectrpc.com/connect/v2"
	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"

	kubernetesv1 "github.com/trevex/chalkos/pkg/api/kubernetes/v1"
	"github.com/trevex/chalkos/pkg/clustersecrets"

	"github.com/trevex/cluster-api-provider-chalkos/internal/machineutil"
	"github.com/trevex/cluster-api-provider-chalkos/pkg/node"
)

// ownsMember tells whether one of the control plane's Machines, those being deleted included,
// owns the etcd member: by its name, or at one of the Machine's peer URLs. A member with another
// name at a Machine's address counts as the Machine's too, so that a member at a Machine's address
// is never removed.
func (s *scope) ownsMember(mem *kubernetesv1.EtcdMember) bool {
	for _, ms := range [][]clusterv1.Machine{s.machines, s.deleting} {
		for i := range ms {
			urls := etcdPeerURLs(&ms[i])
			if mem.GetName() == ms[i].Name || slices.ContainsFunc(mem.GetPeerUrls(), func(u string) bool { return slices.Contains(urls, u) }) {
				return true
			}
		}
	}
	return false
}

// removeOrphanMember removes one etcd member that no Machine owns, as one left behind by a lost
// node or by a hook removed by hand, through a control plane, one per reconcile. It removes only
// when the control plane is initialized, nothing was created or deleted in this reconcile, no
// Machine is being deleted, every Machine joined, and the members without the orphans are one
// healthy voter per Machine that make a quorum of the members as they are, so that the removal
// commits and leaves a quorum. A member without a name, a learner that has not started, is never
// removed: it may be that of a Machine that joins. A pass that waits changes nothing.
func (r *ChalkosControlPlaneReconciler) removeOrphanMember(ctx context.Context, s *scope, sec clustersecrets.Secrets) (ctrl.Result, error) {
	if !s.initialized() || s.stepped || len(s.deleting) > 0 {
		// A Machine's deletion reconciles again once it is gone. The step runs before any other
		// that sets s.stepped; the check keeps it safe should the steps be reordered.
		return ctrl.Result{}, nil
	}
	members, why := r.listMembers(ctx, s, sec, "")
	if why != "" {
		// The health conditions report it and reconcile again.
		return ctrl.Result{}, nil
	}
	var orphans, kept []*kubernetesv1.EtcdMember
	for _, mem := range members {
		if mem.GetName() != "" && !s.ownsMember(mem) {
			orphans = append(orphans, mem)
		} else {
			kept = append(kept, mem)
		}
	}
	if len(orphans) == 0 {
		return ctrl.Result{}, nil
	}
	orphan := orphans[0]
	log := ctrl.LoggerFrom(ctx).WithValues("member", orphan.GetName())
	for i := range s.machines {
		ok, err := r.joined(ctx, s, &s.machines[i], sec)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !ok {
			log.V(1).Info("Not removing an etcd member no Machine owns while a Machine joins", "machine", s.machines[i].Name)
			return ctrl.Result{RequeueAfter: machineutil.RetryAfter}, nil
		}
	}
	if problem := membersProblem(kept, s.machines, nil, ""); problem != "" || len(kept) < quorum(len(members)) {
		log.V(1).Info("Not removing an etcd member no Machine owns: etcd would not keep its quorum", "problem", problem)
		return ctrl.Result{RequeueAfter: machineutil.RetryAfter}, nil
	}
	// The ID finds the member even when its name changes meanwhile; a Machine's name, which has a
	// dash, is never an ID in hex.
	id := fmt.Sprintf("%x", orphan.GetId())
	for i := range s.machines {
		via := &s.machines[i]
		addr := machineutil.InternalIP(via)
		if addr == "" {
			continue
		}
		callCtx, cancel := context.WithTimeout(ctx, machineutil.HookCallTimeout)
		// An orphan leads only when etcd lost the members of Machines; any healthy voter takes over.
		err := r.Node.EtcdRemoveMember(callCtx, addr, sec, via.Name, id, "")
		cancel()
		if err == nil || connect.CodeOf(err) == connect.CodeNotFound {
			if err == nil {
				log.Info("Removed an etcd member no Machine owns", "id", id, "through", via.Name)
				machineutil.Event(r.Recorder, s.cp, nil, corev1.EventTypeNormal, "EtcdMemberRemoved", "RemoveEtcdMember",
					"Removed the etcd member %s (%s), which no Machine owns, through %s", orphan.GetName(), id, via.Name)
			} else {
				log.Info("An etcd member no Machine owns is gone", "id", id, "through", via.Name)
				machineutil.Event(r.Recorder, s.cp, nil, corev1.EventTypeNormal, "EtcdMemberRemoved", "RemoveEtcdMember",
					"The etcd member %s (%s), which no Machine owns, is gone", orphan.GetName(), id)
			}
			s.memberLists = nil
			s.stepped = true
			// No watch reports etcd's members; the requeue reads them again.
			return ctrl.Result{RequeueAfter: machineutil.RetryAfter}, nil
		}
		log.Info("A control plane did not remove an etcd member no Machine owns", "id", id, "through", via.Name, "error", err.Error())
		if !node.TryNextControlPlane(err) {
			break
		}
	}
	return ctrl.Result{RequeueAfter: machineutil.RetryAfter}, nil
}
