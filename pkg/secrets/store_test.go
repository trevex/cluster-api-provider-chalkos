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

package secrets_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/trevex/chalkos/pkg/clustersecrets"
	"github.com/trevex/chalkos/pkg/sdk/rotation"

	"github.com/trevex/cluster-api-provider-chalkos/pkg/secrets"
)

var _ rotation.Store = (*secrets.Store)(nil)

// newStore holds new secrets in a fake API server and returns a Store of them, whose clock is now.
func newStore(t *testing.T, now time.Time, funcs ...interceptor.Funcs) (*secrets.Store, client.Client) {
	t.Helper()
	b := fake.NewClientBuilder()
	for _, f := range funcs {
		b = b.WithInterceptorFuncs(f)
	}
	c := b.Build()
	if _, err := secrets.Ensure(context.Background(), c, cluster, owner, now); err != nil {
		t.Fatal(err)
	}
	return secrets.NewStore(c, cluster, func() time.Time { return now }), c
}

// secret is the secrets Secret as stored.
func secret(t *testing.T, c client.Client) *corev1.Secret {
	t.Helper()
	var s corev1.Secret
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: cluster.Namespace, Name: secrets.Name(cluster.Name)}, &s); err != nil {
		t.Fatal(err)
	}
	return &s
}

// stored are the secrets as stored.
func stored(t *testing.T, c client.Client) clustersecrets.Secrets {
	t.Helper()
	s, ok, err := secrets.Get(context.Background(), c, cluster)
	if err != nil || !ok {
		t.Fatalf("Get = %v, %v", ok, err)
	}
	return s
}

// edit changes the stored secrets as a client other than the Store does, such as chalkctl, keeping
// the annotation.
func edit(t *testing.T, c client.Client, change func(*clustersecrets.Secrets)) {
	t.Helper()
	sec := secret(t, c)
	s := stored(t, c)
	change(&s)
	sec.Data[secrets.Key] = encode(t, s)
	if err := c.Update(context.Background(), sec); err != nil {
		t.Fatal(err)
	}
}

// step loads, changes and saves the secrets once, as a Driver's Step does.
func step(t *testing.T, st *secrets.Store, change func(*clustersecrets.Secrets) rotation.Transition) error {
	t.Helper()
	s, version, err := st.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	tr := change(&s)
	return st.Save(context.Background(), s, version, tr)
}

// begin begins a rotation of kind in s.
func begin(t *testing.T, kind clustersecrets.RotationKind, now time.Time) func(*clustersecrets.Secrets) rotation.Transition {
	return func(s *clustersecrets.Secrets) rotation.Transition {
		if err := s.BeginRotation(kind, now); err != nil {
			t.Fatal(err)
		}
		return rotation.TransitionBegin
	}
}

// end forgets the rotation of s, as EndRotation does once its finish is applied.
func end(s *clustersecrets.Secrets) rotation.Transition {
	s.Rotation = nil
	return rotation.TransitionEnd
}

// endOSCA ends an OS CA rotation as chalkctl does, whatever its phase.
func endOSCA(s *clustersecrets.Secrets) { s.Rotation, s.Accepted.OSCA = nil, nil }

// A rotation's begin records it as running and its end as an outcome, each in the Update that
// saves the secrets.
func TestStoreRecordsBeginAndEnd(t *testing.T) {
	now := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	st, c := newStore(t, now)
	st.Next = secrets.Running{ID: "ca-2026", Kind: clustersecrets.RotateKubernetesCA, Source: "spec"}
	if err := step(t, st, begin(t, clustersecrets.RotateKubernetesCA, now)); err != nil {
		t.Fatal(err)
	}
	rec, err := secrets.RecordOf(secret(t, c))
	if err != nil {
		t.Fatal(err)
	}
	running := st.Next
	running.Begun = now
	if rec.Running == nil || *rec.Running != running || len(rec.Outcomes) != 0 {
		t.Fatalf("record after the begin %+v, want %+v running", rec, running)
	}
	// The bootstrap provider reads the secrets as before, beside the record.
	if got := stored(t, c); got.Rotation == nil || !rec.Running.Is(got.Rotation) {
		t.Fatalf("secrets after the begin: %+v", got.Rotation)
	}

	// The phases between change nothing in the record; the end moves the running rotation to the
	// outcomes.
	if err := step(t, st, func(*clustersecrets.Secrets) rotation.Transition { return rotation.TransitionApplied }); err != nil {
		t.Fatal(err)
	}
	if rec, _ := secrets.RecordOf(secret(t, c)); rec.Running == nil || *rec.Running != running {
		t.Fatalf("record after an applied %+v", rec)
	}
	if err := step(t, st, end); err != nil {
		t.Fatal(err)
	}
	rec, _ = secrets.RecordOf(secret(t, c))
	want := []secrets.Outcome{{ID: "ca-2026", Kind: clustersecrets.RotateKubernetesCA, Source: "spec", Begun: now, FinishedAt: now}}
	if rec.Running != nil || !slices.Equal(rec.Outcomes, want) || !rec.Finished("ca-2026") {
		t.Errorf("record after the end %+v, want %+v", rec, want)
	}
	if r := st.Record(); !slices.Equal(r.Outcomes, want) {
		t.Errorf("Store.Record %+v after its save", r)
	}
	if s, err := st.Secrets(); err != nil || s.Rotation != nil {
		t.Errorf("Store.Secrets still records %+v after the end (%v)", s.Rotation, err)
	}
}

// What Secrets and Record return shares nothing with the Store.
func TestStoreReturnsCopies(t *testing.T) {
	now := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	st, _ := newStore(t, now)
	st.Next = secrets.Running{ID: "ca-2026", Kind: clustersecrets.RotateNodeCA, Source: "spec"}
	if err := step(t, st, begin(t, clustersecrets.RotateNodeCA, now)); err != nil {
		t.Fatal(err)
	}
	rec := st.Record()
	rec.Running.ID = "changed"
	sec, err := st.Secrets()
	if err != nil {
		t.Fatal(err)
	}
	sec.Rotation.Kind = clustersecrets.RotateOSCA
	if st.Record().Running.ID != "ca-2026" {
		t.Error("changing what Record returned changed the Store's record")
	}
	if s, _ := st.Secrets(); s.Rotation.Kind != clustersecrets.RotateNodeCA {
		t.Error("changing what Secrets returned changed the Store's secrets")
	}
}

// A begin without the rotation to record, or with one of another kind, is refused before anything
// is written.
func TestStoreBeginNeedsTheRotation(t *testing.T) {
	now := time.Now()
	for name, next := range map[string]secrets.Running{
		"none":         {},
		"another kind": {ID: "ca-2026", Kind: clustersecrets.RotateNodeCA, Source: "spec"},
	} {
		t.Run(name, func(t *testing.T) {
			st, c := newStore(t, now)
			st.Next = next
			before := secret(t, c).ResourceVersion
			err := step(t, st, begin(t, clustersecrets.RotateOSCA, now))
			if after := secret(t, c).ResourceVersion; err == nil || after != before {
				t.Fatalf("save: %v, Secret written: %v", err, after != before)
			}
		})
	}
}

// A begin while the record still names a running rotation, one that ended outside the Store and
// was not settled, records that one as finished first.
func TestStoreBeginFinishesTheLeftover(t *testing.T) {
	now := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	st, c := newStore(t, now)
	st.Next = secrets.Running{ID: "os-2026", Kind: clustersecrets.RotateOSCA, Source: "spec"}
	if err := step(t, st, begin(t, clustersecrets.RotateOSCA, now)); err != nil {
		t.Fatal(err)
	}
	edit(t, c, endOSCA)
	st.Next = secrets.Running{ID: "node-2026", Kind: clustersecrets.RotateNodeCA, Source: "spec"}
	if err := step(t, st, begin(t, clustersecrets.RotateNodeCA, now)); err != nil {
		t.Fatal(err)
	}
	rec, _ := secrets.RecordOf(secret(t, c))
	if !rec.Finished("os-2026") || rec.Running == nil || rec.Running.ID != "node-2026" {
		t.Errorf("record %+v", rec)
	}
}

// A Save after the Secret moved on fails with ErrConflict, both when the Store sees the version
// moved on and when the API server refuses the Update.
func TestStoreConflict(t *testing.T) {
	now := time.Now()
	t.Run("stale version", func(t *testing.T) {
		st, _ := newStore(t, now)
		s, version, err := st.Load(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Save(context.Background(), s, version+"0", rotation.TransitionNone); !errors.Is(err, rotation.ErrConflict) {
			t.Fatalf("save: %v, want ErrConflict", err)
		}
	})
	t.Run("concurrent update", func(t *testing.T) {
		st, c := newStore(t, now)
		s, version, err := st.Load(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		other := secret(t, c)
		other.Labels["touched"] = "yes"
		if err := c.Update(context.Background(), other); err != nil {
			t.Fatal(err)
		}
		if err := st.Save(context.Background(), s, version, rotation.TransitionNone); !errors.Is(err, rotation.ErrConflict) {
			t.Fatalf("save: %v, want ErrConflict", err)
		}
		if _, ok := secret(t, c).Labels["touched"]; !ok {
			t.Error("the refused Save overwrote the other update")
		}
	})
	t.Run("no load", func(t *testing.T) {
		st, _ := newStore(t, now)
		if err := st.Save(context.Background(), clustersecrets.Secrets{}, "1", rotation.TransitionNone); !errors.Is(err, rotation.ErrConflict) {
			t.Fatalf("save: %v, want ErrConflict", err)
		}
	})
	// The driver loads again before it delivers, as a fence: the Save with the first version
	// succeeds while the Secret did not move on, and fails once it did.
	t.Run("fence unchanged", func(t *testing.T) {
		st, _ := newStore(t, now)
		s, version, err := st.Load(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := st.Load(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := st.Save(context.Background(), s, version, rotation.TransitionNone); err != nil {
			t.Fatalf("save: %v", err)
		}
	})
	t.Run("fence moved on", func(t *testing.T) {
		st, c := newStore(t, now)
		s, version, err := st.Load(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		edit(t, c, func(*clustersecrets.Secrets) {})
		if _, _, err := st.Load(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := st.Save(context.Background(), s, version, rotation.TransitionNone); !errors.Is(err, rotation.ErrConflict) {
			t.Fatalf("save: %v, want ErrConflict", err)
		}
	})
}

// The outcomes keep the newest MaxOutcomes; the oldest one whose id is not kept goes first, so an
// entry of spec.rotations that finished never drops out while it stays in the list.
func TestStoreTrimsOutcomes(t *testing.T) {
	now := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	st, c := newStore(t, now)
	st.Keep = []string{"r0"}
	// The rotations are r0, rb, rc, …, rq.
	for i := range secrets.MaxOutcomes + 1 {
		st.Next = secrets.Running{ID: "r" + string(rune('a'+i)), Kind: clustersecrets.RotateNodeCA, Source: "spec"}
		if i == 0 {
			st.Next.ID = "r0"
		}
		if err := step(t, st, begin(t, clustersecrets.RotateNodeCA, now)); err != nil {
			t.Fatal(err)
		}
		if err := step(t, st, end); err != nil {
			t.Fatal(err)
		}
	}
	rec, _ := secrets.RecordOf(secret(t, c))
	if len(rec.Outcomes) != secrets.MaxOutcomes || !rec.Finished("r0") || rec.Finished("rb") || !rec.Finished("rq") {
		ids := make([]string, len(rec.Outcomes))
		for i, o := range rec.Outcomes {
			ids[i] = o.ID
		}
		t.Errorf("outcomes %v, want r0 kept and rb, the oldest other, dropped", ids)
	}
}

// A running rotation the secrets no longer record, as one ended with chalkctl, is settled as
// finished: also when another rotation, of its kind or another, began outside the Store since.
func TestStoreSettles(t *testing.T) {
	now := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	for name, outside := range map[string]func(*clustersecrets.Secrets){
		"ended": endOSCA,
		"another kind": func(s *clustersecrets.Secrets) {
			endOSCA(s)
			if err := s.BeginRotation(clustersecrets.RotateNodeCA, now); err != nil {
				t.Fatal(err)
			}
		},
		"same kind begun again": func(s *clustersecrets.Secrets) {
			endOSCA(s)
			if err := s.BeginRotation(clustersecrets.RotateOSCA, now.Add(time.Hour)); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			st, c := newStore(t, now)
			st.Next = secrets.Running{ID: "ca-2026", Kind: clustersecrets.RotateOSCA, Source: "spec"}
			if err := step(t, st, begin(t, clustersecrets.RotateOSCA, now)); err != nil {
				t.Fatal(err)
			}
			if settled, err := st.Settle(context.Background()); err != nil || settled {
				t.Fatalf("a settle while the rotation runs: %v, %v", settled, err)
			}

			edit(t, c, outside)
			want := encode(t, stored(t, c))
			loaded, _, err := st.Load(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			// What Load returned is the caller's to change; the settle writes the secrets as stored.
			loaded.RecoverySecret[0] ^= 1
			loaded.Rotation = nil
			settled, err := st.Settle(context.Background())
			if err != nil || !settled {
				t.Fatalf("settle: %v, %v", settled, err)
			}
			rec, _ := secrets.RecordOf(secret(t, c))
			if rec.Running != nil || !rec.Finished("ca-2026") {
				t.Errorf("record %+v", rec)
			}
			if got := encode(t, stored(t, c)); !bytes.Equal(got, want) {
				t.Error("the settle wrote other secrets")
			}
			if settled, err := st.Settle(context.Background()); err != nil || settled {
				t.Errorf("a second settle: %v, %v", settled, err)
			}
		})
	}
}

// A settle whose Update fails reports that it settled nothing.
func TestStoreSettleFails(t *testing.T) {
	now := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	refuse := false
	st, c := newStore(t, now, interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if refuse {
				return errors.New("refused")
			}
			return c.Update(ctx, obj, opts...)
		},
	})
	st.Next = secrets.Running{ID: "ca-2026", Kind: clustersecrets.RotateOSCA, Source: "spec"}
	if err := step(t, st, begin(t, clustersecrets.RotateOSCA, now)); err != nil {
		t.Fatal(err)
	}
	edit(t, c, endOSCA)
	if _, _, err := st.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	refuse = true
	if settled, err := st.Settle(context.Background()); err == nil || settled {
		t.Fatalf("settle: %v, %v; want an error and nothing settled", settled, err)
	}
	if st.Record().Running == nil {
		t.Error("the failed settle changed the Store's record")
	}
}

// FenceInstall writes its annotation, and only that, while the Secret is at the version given,
// which moves the Secret on; at another version it writes nothing and reports the change.
func TestFenceInstall(t *testing.T) {
	ctx := context.Background()
	st, c := newStore(t, time.Now())
	st.Next = secrets.Running{ID: "nc", Kind: clustersecrets.RotateNodeCA, Source: "spec"}
	if err := step(t, st, begin(t, clustersecrets.RotateNodeCA, time.Now())); err != nil {
		t.Fatal(err)
	}
	before := secret(t, c)
	ok, err := secrets.FenceInstall(ctx, c, cluster, before.ResourceVersion, "w1", fenceTime)
	if err != nil || !ok {
		t.Fatalf("FenceInstall = %v, %v; want fenced", ok, err)
	}
	after := secret(t, c)
	if after.ResourceVersion == before.ResourceVersion || !strings.HasPrefix(after.Annotations[secrets.InstallAnnotation], "w1@2026-11-29T20:00:00Z/") {
		t.Errorf("version %s → %s, annotation %q", before.ResourceVersion, after.ResourceVersion, after.Annotations[secrets.InstallAnnotation])
	}
	if after.Annotations[secrets.RecordAnnotation] != before.Annotations[secrets.RecordAnnotation] || string(after.Data[secrets.Key]) != string(before.Data[secrets.Key]) {
		t.Error("the fence changed the record or the secrets")
	}
	ok, err = secrets.FenceInstall(ctx, c, cluster, before.ResourceVersion, "w2", fenceTime)
	if err != nil || ok {
		t.Fatalf("FenceInstall at the old version = %v, %v; want not fenced", ok, err)
	}
	if got := secret(t, c); got.ResourceVersion != after.ResourceVersion {
		t.Error("a refused fence wrote the Secret")
	}
}

// A pinned Store refuses a Load once another writer, such as an install's fence, moved the Secret
// on from the pinned version; its own saves move the pin along.
func TestStorePin(t *testing.T) {
	ctx := context.Background()
	st, c := newStore(t, time.Now())
	if _, _, err := st.Load(ctx); err != nil {
		t.Fatal(err)
	}
	st.Pin()
	st.Next = secrets.Running{ID: "nc", Kind: clustersecrets.RotateNodeCA, Source: "spec"}
	if err := step(t, st, begin(t, clustersecrets.RotateNodeCA, time.Now())); err != nil {
		t.Fatalf("a step after the pin: %v", err)
	}
	if _, _, err := st.Load(ctx); err != nil {
		t.Fatalf("a Load after the Store's own save: %v", err)
	}
	if ok, err := secrets.FenceInstall(ctx, c, cluster, secret(t, c).ResourceVersion, "w1", fenceTime); err != nil || !ok {
		t.Fatalf("FenceInstall = %v, %v", ok, err)
	}
	if _, _, err := st.Load(ctx); !errors.Is(err, rotation.ErrConflict) {
		t.Fatalf("a Load after the fence: %v, want ErrConflict", err)
	}
}

// fenceTime is when the fences of the tests begin their installs.
var fenceTime = time.Date(2026, 11, 29, 20, 0, 0, 0, time.UTC)

// Two attempts of one ChalkosConfig's install within the same instant each move the Secret on,
// so a Store pinned after the first fence conflicts after the second.
func TestFenceInstallRetried(t *testing.T) {
	ctx := context.Background()
	st, c := newStore(t, time.Now())
	ok, err := secrets.FenceInstall(ctx, c, cluster, secret(t, c).ResourceVersion, "w1", fenceTime)
	if err != nil || !ok {
		t.Fatalf("the first fence = %v, %v", ok, err)
	}
	first := secret(t, c)
	if _, _, err := st.Load(ctx); err != nil {
		t.Fatal(err)
	}
	st.Pin()
	ok, err = secrets.FenceInstall(ctx, c, cluster, first.ResourceVersion, "w1", fenceTime)
	if err != nil || !ok {
		t.Fatalf("the second fence = %v, %v", ok, err)
	}
	second := secret(t, c)
	if second.ResourceVersion == first.ResourceVersion || second.Annotations[secrets.InstallAnnotation] == first.Annotations[secrets.InstallAnnotation] {
		t.Fatalf("the second fence left the version %s and the annotation %q as they were", second.ResourceVersion, second.Annotations[secrets.InstallAnnotation])
	}
	if _, _, err := st.Load(ctx); !errors.Is(err, rotation.ErrConflict) {
		t.Fatalf("a Load pinned before the second fence: %v, want ErrConflict", err)
	}
}
