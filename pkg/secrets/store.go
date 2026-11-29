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

package secrets

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/trevex/chalkos/pkg/clustersecrets"
	"github.com/trevex/chalkos/pkg/sdk/rotation"
)

// RecordAnnotation holds, on the secrets Secret, the control-plane provider's Record of the
// rotations it runs, as JSON. It sits beside the secrets so that it is written in the same update
// as a rotation's begin and end, and survives what the ChalkosControlPlane's status may not, such
// as a restore or clusterctl move. Whoever edits the Secret by hand must keep it: without it the
// provider forgets the rotations that finished, so their entries of spec.rotations run again, and
// takes the rotation it runs for one begun outside it, which it no longer steps.
const RecordAnnotation = "controlplane.cluster.x-k8s.io/chalkos-rotations"

// MaxOutcomes is how many finished rotations a Record keeps.
const MaxOutcomes = 16

// InstallAnnotation holds, on the secrets Secret, the install the bootstrap provider began last:
// the ChalkosConfig's name, the time and a random nonce, as name@RFC3339Nano/nonce, which differs
// from attempt to attempt. Writing it moves the Secret's resourceVersion, which fences the install against a rotation: a rotation Step that loaded the
// secrets before the install began conflicts on its save, and one that loads them after it sees
// the install running when it lists the Machines.
const InstallAnnotation = "bootstrap.cluster.x-k8s.io/chalkos-install"

// FenceInstall writes InstallAnnotation for an install of the ChalkosConfig named config begun at
// now, on the secrets Secret of cluster, the Cluster's namespace and name, on condition that the
// Secret is still at version, the resourceVersion the install's secrets were read at. It tells
// whether it was: false when the secrets changed since, so the install must be built again from
// them. It changes nothing else of the Secret. The nonce keeps an attempt retried within the
// clock's resolution from writing the value already there, a patch that would not move the
// resourceVersion and so would fence nothing.
func FenceInstall(ctx context.Context, c client.Writer, cluster client.ObjectKey, version, config string, now time.Time) (bool, error) {
	nonce := make([]byte, 4)
	if _, err := rand.Read(nonce); err != nil {
		return false, err
	}
	value := config + "@" + now.UTC().Format(time.RFC3339Nano) + "/" + hex.EncodeToString(nonce)
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"resourceVersion": version,
		"annotations":     map[string]string{InstallAnnotation: value},
	}})
	if err != nil {
		return false, err
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: cluster.Namespace, Name: Name(cluster.Name)}}
	switch err := c.Patch(ctx, secret, client.RawPatch(types.MergePatchType, patch)); {
	case apierrors.IsConflict(err):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("fence the install on the Secret %s: %w", client.ObjectKeyFromObject(secret), err)
	}
	return true, nil
}

// Record is the control-plane provider's record of the rotations of a cluster's secrets: the one
// that runs, and the last MaxOutcomes that finished, the oldest first.
type Record struct {
	Running  *Running  `json:"running,omitempty"`
	Outcomes []Outcome `json:"outcomes,omitempty"`
}

// Running is a rotation the provider began: its id, its kind, what started it, "spec" or
// "policy", and when the secrets say it began, which with the kind tells it from a rotation of the
// same kind begun since.
type Running struct {
	ID     string                      `json:"id"`
	Kind   clustersecrets.RotationKind `json:"kind"`
	Source string                      `json:"source"`
	Begun  time.Time                   `json:"begun,omitzero"`
}

// Outcome is a rotation the provider finished, and when.
type Outcome struct {
	ID         string                      `json:"id"`
	Kind       clustersecrets.RotationKind `json:"kind"`
	Source     string                      `json:"source"`
	Begun      time.Time                   `json:"begun,omitzero"`
	FinishedAt time.Time                   `json:"finishedAt"`
}

// Finished tells whether the record lists a rotation of the id as finished.
func (r Record) Finished(id string) bool {
	return slices.ContainsFunc(r.Outcomes, func(o Outcome) bool { return o.ID == id })
}

// Is tells whether the rotation the secrets record is this one: of its kind and begun when it was.
func (r Running) Is(rot *clustersecrets.Rotation) bool {
	return rot != nil && rot.Kind == r.Kind && rot.Begun.Equal(r.Begun)
}

// clone is a copy of the record that shares nothing with it.
func (r Record) clone() Record {
	c := Record{Outcomes: slices.Clone(r.Outcomes)}
	if r.Running != nil {
		running := *r.Running
		c.Running = &running
	}
	return c
}

// RecordOf reads the Record of the secrets Secret; an empty one when it has none.
func RecordOf(secret *corev1.Secret) (Record, error) {
	var r Record
	data, ok := secret.Annotations[RecordAnnotation]
	if !ok {
		return r, nil
	}
	if err := json.Unmarshal([]byte(data), &r); err != nil {
		return Record{}, fmt.Errorf("the Secret %s/%s's annotation %s: %w", secret.Namespace, secret.Name, RecordAnnotation, err)
	}
	return r, nil
}

// Store keeps a cluster's secrets in the secrets Secret for the rotation driver, with the
// Secret's resourceVersion as the version, and writes the Record in the same update as a
// rotation's begin and end. It reads with c's Get, which must not read from a cache, and writes
// with its Update. A Store serves the Steps of one reconcile; one Driver at a time steps it.
type Store struct {
	c   client.Client
	key client.ObjectKey
	now func() time.Time

	// Next is the rotation a save of TransitionBegin records as running; the Store adds when it
	// began.
	Next Running
	// Keep are the ids that trimming the outcomes keeps, those of spec.rotations.
	Keep []string

	// pinned is the version Pin fixed, which every later Load must find; empty while unpinned.
	pinned string

	// secret, secrets and record are as last loaded or saved.
	secret  *corev1.Secret
	secrets clustersecrets.Secrets
	record  Record
}

var _ rotation.Store = (*Store)(nil)

// NewStore returns the Store of the secrets Secret of cluster, the Cluster's namespace and name,
// which dates the outcomes with now.
func NewStore(c client.Client, cluster client.ObjectKey, now func() time.Time) *Store {
	return &Store{c: c, key: client.ObjectKey{Namespace: cluster.Namespace, Name: Name(cluster.Name)}, now: now}
}

// Load reads the secrets and the Record, keeps them with the Secret, and returns a copy of the
// secrets with the Secret's resourceVersion. Once pinned, it fails with an error that wraps
// rotation.ErrConflict when the Secret is at another version than Pin fixed.
func (s *Store) Load(ctx context.Context) (clustersecrets.Secrets, string, error) {
	var secret corev1.Secret
	if err := s.c.Get(ctx, s.key, &secret); err != nil {
		return clustersecrets.Secrets{}, "", err
	}
	if s.pinned != "" && secret.ResourceVersion != s.pinned {
		return clustersecrets.Secrets{}, "", fmt.Errorf("%w: the Secret %s moved on from version %s, at which the Machines were listed", rotation.ErrConflict, s.key, s.pinned)
	}
	sec, err := decode(&secret)
	if err != nil {
		return clustersecrets.Secrets{}, "", err
	}
	rec, err := RecordOf(&secret)
	if err != nil {
		return clustersecrets.Secrets{}, "", err
	}
	out, err := sec.Clone()
	if err != nil {
		return clustersecrets.Secrets{}, "", err
	}
	s.secret, s.secrets, s.record = &secret, sec, rec
	return out, secret.ResourceVersion, nil
}

// Save writes sec, and the Record as t changes it, unless the Secret moved on from version since
// the Load: then it fails with an error that wraps rotation.ErrConflict. A begin while the record
// still names a running rotation records that one as finished first, as Settle does.
func (s *Store) Save(ctx context.Context, sec clustersecrets.Secrets, version string, t rotation.Transition) error {
	if s.secret == nil || s.secret.ResourceVersion != version {
		return fmt.Errorf("%w: the Secret %s is not at version %s", rotation.ErrConflict, s.key, version)
	}
	rec := s.record.clone()
	switch t {
	case rotation.TransitionBegin:
		if s.Next.ID == "" || sec.Rotation == nil || sec.Rotation.Kind != s.Next.Kind {
			return fmt.Errorf("the rotation to record as running is %+v, not one of the %s the secrets begin", s.Next, kindOf(sec.Rotation))
		}
		rec = s.finish(rec)
		next := s.Next
		next.Begun = sec.Rotation.Begun
		rec.Running = &next
	case rotation.TransitionEnd:
		rec = s.finish(rec)
	}
	return s.write(ctx, sec, rec)
}

// kindOf is the kind of r, or "none".
func kindOf(r *clustersecrets.Rotation) clustersecrets.RotationKind {
	if r == nil {
		return "none"
	}
	return r.Kind
}

// finish moves the running rotation of rec to its outcomes, finished now, and trims them to
// MaxOutcomes, dropping the oldest whose id Keep does not list.
func (s *Store) finish(rec Record) Record {
	if r := rec.Running; r != nil {
		rec.Outcomes = append(rec.Outcomes, Outcome{ID: r.ID, Kind: r.Kind, Source: r.Source, Begun: r.Begun, FinishedAt: s.now().UTC().Truncate(time.Second)})
	}
	rec.Running = nil
	for len(rec.Outcomes) > MaxOutcomes {
		i := max(slices.IndexFunc(rec.Outcomes, func(o Outcome) bool { return !slices.Contains(s.Keep, o.ID) }), 0)
		rec.Outcomes = slices.Delete(rec.Outcomes, i, i+1)
	}
	return rec
}

// Settle records a running rotation that the secrets as loaded no longer record, as one a client
// other than the provider ended, possibly beginning another since, as finished now. It tells
// whether it did.
func (s *Store) Settle(ctx context.Context) (bool, error) {
	r := s.record.Running
	if s.secret == nil || r == nil || r.Is(s.secrets.Rotation) {
		return false, nil
	}
	if err := s.write(ctx, s.secrets, s.finish(s.record.clone())); err != nil {
		return false, err
	}
	return true, nil
}

// write updates the Secret, as loaded, with sec and rec. The Update carries the loaded
// resourceVersion, so the API server refuses it once the Secret moved on.
func (s *Store) write(ctx context.Context, sec clustersecrets.Secrets, rec Record) error {
	data, err := sec.Encode()
	if err != nil {
		return err
	}
	ann, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	kept, err := sec.Clone()
	if err != nil {
		return err
	}
	secret := s.secret.DeepCopy()
	if secret.Annotations == nil {
		secret.Annotations = map[string]string{}
	}
	secret.Annotations[RecordAnnotation] = string(ann)
	secret.Data[Key] = data
	if err := s.c.Update(ctx, secret); err != nil {
		if apierrors.IsConflict(err) {
			return fmt.Errorf("%w: %w", rotation.ErrConflict, err)
		}
		return err
	}
	if s.pinned != "" {
		s.pinned = secret.ResourceVersion
	}
	s.secret, s.secrets, s.record = secret, kept, rec
	return nil
}

// Pin fixes the version of the Secret as last loaded or saved, at which the caller read what the
// Steps depend on, such as the Machines that take part: every later Load fails with an error that
// wraps rotation.ErrConflict once another writer moved the Secret on, as the bootstrap provider
// does with InstallAnnotation when an install begins. The Store's own saves move the pin along.
func (s *Store) Pin() {
	if s.secret != nil {
		s.pinned = s.secret.ResourceVersion
	}
}

// Secrets returns a copy of the secrets as last loaded or saved.
func (s *Store) Secrets() (clustersecrets.Secrets, error) { return s.secrets.Clone() }

// Record returns a copy of the Record as last loaded or saved.
func (s *Store) Record() Record { return s.record.clone() }
