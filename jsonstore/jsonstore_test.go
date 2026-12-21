package jsonstore_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/djylb/rollout"
	"github.com/djylb/rollout/jsonstore"
)

type state = rollout.State[string, int]
type change = jsonstore.Change[string, int]

var (
	errStale = errors.New("stale revision")
	errBoom  = errors.New("boom")
)

const runID = "run-1"

// slot is one row with a revision, as a database table would keep it.
type slot struct {
	mu  sync.Mutex
	raw []byte
	rev uint64
}

func (r *slot) load(_ context.Context) (jsonstore.Snapshot, jsonstore.Save[string, int], error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rev := r.rev
	return jsonstore.Snapshot{Raw: r.raw, Revision: rev}, func(ctx context.Context, c change, write func(context.Context) error) (uint64, error) {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.rev != rev {
			return 0, errStale
		}
		if write != nil {
			if err := write(ctx); err != nil {
				return 0, err
			}
		}
		r.raw, r.rev = c.Raw, r.rev+1
		return r.rev, nil
	}, nil
}

func newStore(t *testing.T, r *slot, onCommit func(context.Context, change)) *jsonstore.Store[string, int] {
	t.Helper()
	s, err := jsonstore.New(jsonstore.Config[string, int]{Load: r.load, OnCommit: onCommit})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// The stored form is fixed: rows written by earlier releases must stay readable.
const golden = `{"InFlight":false,"Plan":{"ManualStart":true,"Batches":[{"Name":"b","Targets":["a","c"],"Actions":null,"Window":60000000000,"Grace":0,"OnFailure":1,"OnResume":0,"RollbackScope":0}],"StartAt":"0001-01-01T00:00:00Z"},"Data":7,"RunID":"run-1","Phase":"observing","Reason":"","Started":"2026-01-02T03:04:05Z","Since":"2026-01-02T03:04:06Z","Attempt":2,"Batch":0,"Action":0,"Target":1}`

func goldenState() state {
	return state{
		Plan: rollout.Plan[string]{ManualStart: true, Batches: []rollout.Batch[string]{
			{Name: "b", Targets: []string{"a", "c"}, Window: time.Minute, OnFailure: rollout.RollbackAndPause},
		}},
		Data: 7, RunID: runID, Phase: rollout.Observing, Attempt: 2, Target: 1,
		Started: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), Since: time.Date(2026, 1, 2, 3, 4, 6, 0, time.UTC),
	}
}

func TestFormatIsStable(t *testing.T) {
	raw, err := jsonstore.Marshal(goldenState())
	if err != nil || string(raw) != golden {
		t.Fatalf("marshal = %s, %v", raw, err)
	}
	s, err := jsonstore.Unmarshal[string, int]([]byte(golden))
	if err != nil || s.RunID != runID || s.Phase != rollout.Observing || s.Target != 1 || s.Plan.Batches[0].Targets[1] != "c" {
		t.Fatalf("unmarshal = %+v, %v", s, err)
	}
}

func TestEmptyAndCorruptRows(t *testing.T) {
	for _, raw := range [][]byte{nil, {}} {
		if s, err := jsonstore.Unmarshal[string, int](raw); err != nil || s.Phase != rollout.Idle {
			t.Fatalf("empty = %+v, %v", s, err)
		}
	}
	for _, raw := range []string{`{`, `[]`, `{"Phase":"done"}`, `{"RunID":""}`} {
		_, err := jsonstore.Unmarshal[string, int]([]byte(raw))
		if !errors.Is(err, jsonstore.ErrCorrupt) || !errors.Is(err, rollout.ErrInvalid) {
			t.Fatalf("%s: %v", raw, err)
		}
	}
	r := &slot{raw: []byte(`{"Phase":"done"}`)}
	if _, c, err := newStore(t, r, nil).Load(context.Background()); !errors.Is(err, jsonstore.ErrCorrupt) || c != nil {
		t.Fatal("corrupt row loaded", err)
	}
}

func TestNewValidates(t *testing.T) {
	if _, err := jsonstore.New(jsonstore.Config[string, int]{}); !errors.Is(err, rollout.ErrInvalid) {
		t.Fatal(err)
	}
	s, err := jsonstore.New(jsonstore.Config[string, int]{Load: func(context.Context) (jsonstore.Snapshot, jsonstore.Save[string, int], error) {
		return jsonstore.Snapshot{}, nil, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = s.Load(context.Background()); !errors.Is(err, rollout.ErrInvalid) {
		t.Fatal("missing save accepted", err)
	}
}

func TestCommitIsBoundToLoadedRevision(t *testing.T) {
	ctx := context.Background()
	r := &slot{}
	var seen []change
	s := newStore(t, r, func(_ context.Context, c change) { seen = append(seen, c) })
	if l, err := s.Latest(); err != nil || l.RunID != "" {
		t.Fatalf("latest before load = %+v, %v", l, err)
	}
	prev, first, err := s.Load(ctx)
	if err != nil || prev.RunID != "" {
		t.Fatal(prev, err)
	}
	_, stale, _ := s.Load(ctx)
	next := goldenState()
	if err = first(ctx, next, nil); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 1 {
		t.Fatalf("got %d callbacks", len(seen))
	}
	prev, err = seen[0].Prev()
	if err != nil || prev.RunID != "" || string(r.raw) != golden || seen[0].Next.RunID != runID || string(seen[0].Raw) != golden {
		t.Fatalf("raw=%s seen=%+v", r.raw, seen)
	}
	if err = stale(ctx, next, nil); !errors.Is(err, errStale) || len(seen) != 1 {
		t.Fatalf("stale commit = %v, %d callbacks", err, len(seen))
	}
	if l, lerr := s.Latest(); lerr != nil || l.RunID != runID || l.Target != 1 {
		t.Fatalf("latest = %+v, %v", l, lerr)
	}
}

func TestFailedWriteKeepsRowAndCache(t *testing.T) {
	ctx := context.Background()
	r := &slot{}
	s := newStore(t, r, func(context.Context, change) { t.Fatal("callback after failure") })
	_, commit, _ := s.Load(ctx)
	if err := commit(ctx, goldenState(), func(context.Context) error { return errBoom }); !errors.Is(err, errBoom) || r.raw != nil {
		t.Fatal(err, r.raw)
	}
	if l, _ := s.Latest(); l.RunID != "" {
		t.Fatal("cache advanced")
	}
}

func TestEngineResumesThroughStore(t *testing.T) {
	ctx := context.Background()
	r := &slot{}
	ok := func(context.Context, state, *int) (rollout.Result, error) {
		return rollout.Result{Verdict: rollout.Pass}, nil
	}
	hooks := rollout.Hooks[string, int]{Apply: ok, Sample: ok}
	e, err := rollout.New(newStore(t, r, nil), hooks, rollout.Config{})
	if err != nil {
		t.Fatal(err)
	}
	plan := rollout.Plan[string]{Batches: []rollout.Batch[string]{{Targets: []string{"a"}}}}
	if err = e.Start(ctx, plan, 1); err != nil {
		t.Fatal(err)
	}
	// A fresh process sees only the stored bytes.
	e, err = rollout.New(newStore(t, r, nil), hooks, rollout.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err = e.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if s, err := e.Status(ctx); err != nil || s.Phase != rollout.Done {
		t.Fatalf("status = %+v, %v", s, err)
	}
}

func ExampleStore() {
	var row []byte
	var revision uint64 // the application's storage for one slot
	store, err := jsonstore.New(jsonstore.Config[string, string]{
		Load: func(context.Context) (jsonstore.Snapshot, jsonstore.Save[string, string], error) {
			return jsonstore.Snapshot{Raw: row, Revision: revision}, func(_ context.Context, c jsonstore.Change[string, string], _ func(context.Context) error) (uint64, error) {
				row = c.Raw // a real store compares its revision and runs write in one transaction
				revision++
				return revision, nil
			}, nil
		},
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	ok := func(context.Context, rollout.State[string, string], *string) (rollout.Result, error) {
		return rollout.Result{Verdict: rollout.Pass}, nil
	}
	engine, err := rollout.New(store, rollout.Hooks[string, string]{Apply: ok, Sample: ok}, rollout.Config{})
	if err != nil {
		fmt.Println(err)
		return
	}
	plan := rollout.Plan[string]{Batches: []rollout.Batch[string]{{Targets: []string{"canary"}}}}
	_ = engine.Start(context.Background(), plan, "2.0")
	_ = engine.Poll(context.Background())
	s, _ := store.Latest()
	fmt.Println(s.Phase, s.Data)
	// Output: done 2.0
}

func TestLatestAfterOverlappingCommits(t *testing.T) {
	ctx := t.Context()
	r := new(slot)
	var store *jsonstore.Store[string, int]
	load := func(ctx context.Context) (jsonstore.Snapshot, jsonstore.Save[string, int], error) {
		snap, save, err := r.load(ctx)
		return snap, func(ctx context.Context, c change, write func(context.Context) error) (uint64, error) {
			saved, saveErr := save(ctx, c, write)
			if saveErr != nil {
				return 0, saveErr
			}
			if c.Next.Data == 1 {
				// A second writer commits while the first Save is returning.
				next, commit, loadErr := store.Load(ctx)
				if loadErr != nil {
					return 0, loadErr
				}
				next.Data++
				return saved, commit(ctx, next, nil)
			}
			return saved, nil
		}, err
	}
	var err error
	store, err = jsonstore.New(jsonstore.Config[string, int]{Load: load})
	if err != nil {
		t.Fatal(err)
	}
	_, commit, err := store.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = commit(ctx, state{RunID: runID, Data: 1}, nil); err != nil {
		t.Fatal(err)
	}
	if latest, latestErr := store.Latest(); latestErr != nil || latest.Data != 2 {
		t.Fatal(latest, latestErr)
	}
}

func TestPreviousCheckpointIsDetached(t *testing.T) {
	ctx := t.Context()
	r := &slot{raw: []byte(golden)}
	s := newStore(t, r, func(_ context.Context, c change) {
		prev, err := c.Prev()
		if err != nil {
			t.Fatal(err)
		}
		if got := prev.Current().Targets[0]; got != "a" {
			t.Errorf("previous target = %q", got)
		}
	})
	next, commit, err := s.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	next.Current().Targets[0] = "updated"
	if err = commit(ctx, next, nil); err != nil {
		t.Fatal(err)
	}
	clear(r.raw)
	if latest, latestErr := s.Latest(); latestErr != nil || latest.Current().Targets[0] != "updated" {
		t.Fatal(latest, latestErr)
	}
}

func BenchmarkCommit(b *testing.B) {
	s, err := jsonstore.New(jsonstore.Config[string, int]{Load: new(slot).load})
	if err != nil {
		b.Fatal(err)
	}
	next := goldenState()
	ctx := b.Context()
	for b.Loop() {
		_, commit, loadErr := s.Load(ctx)
		if loadErr != nil {
			b.Fatal(loadErr)
		}
		if err = commit(ctx, next, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func FuzzCheckpoint(f *testing.F) {
	f.Add([]byte(golden))
	f.Add([]byte(`{"RunID":"run","Data":-9,"Plan":{"Batches":[{"Targets":["a"]}]}}`))
	f.Add([]byte("null"))
	f.Add([]byte(`{"RunID":"r","Phase":"done"}`))
	f.Add([]byte(`{"Phase":"applying"}`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		s, err := jsonstore.Unmarshal[string, int](raw)
		if err != nil {
			if !errors.Is(err, jsonstore.ErrCorrupt) {
				t.Fatal(err)
			}
			return
		}
		if len(raw) == 0 {
			return
		}
		if s.RunID == "" {
			t.Fatal("accepted checkpoint without run id")
		}
		encoded, err := jsonstore.Marshal(s)
		if err != nil {
			return
		}
		again, err := jsonstore.Unmarshal[string, int](encoded)
		if err != nil || again.Invocation() != s.Invocation() || again.Data != s.Data {
			t.Fatal("lost invocation", err)
		}
	})
}

func TestRevisionOrderAndContract(t *testing.T) {
	var raw []byte
	var rev, saved uint64
	var called, notified bool
	s, err := jsonstore.New(jsonstore.Config[string, int]{Load: func(context.Context) (jsonstore.Snapshot, jsonstore.Save[string, int], error) {
		return jsonstore.Snapshot{Raw: raw, Revision: rev}, func(context.Context, change, func(context.Context) error) (uint64, error) {
			called = true
			return saved, nil
		}, nil
	}, OnCommit: func(context.Context, change) { notified = true }})
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []uint8{10, 30, 20} {
		rev = uint64(n)
		raw, err = jsonstore.Marshal(state{RunID: runID, Data: int(n)})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err = s.Load(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if latest, e := s.Latest(); e != nil || latest.Data != 30 {
		t.Fatal(latest, e)
	}
	rev = 30
	if _, commit, e := s.Load(t.Context()); !errors.Is(e, jsonstore.ErrRevision) || commit != nil {
		t.Error("accepted reused revision", e)
	}
	for _, r := range []uint64{40, ^uint64(0)} {
		rev, saved = r, r
		called = false
		next, commit, e := s.Load(t.Context())
		if e != nil {
			t.Fatal(e)
		}
		if e = commit(t.Context(), next, nil); !errors.Is(e, jsonstore.ErrRevision) || notified {
			t.Error("accepted invalid save", r, e)
		}
		if r == ^uint64(0) && called {
			t.Error("called Save at exhausted revision")
		}
	}
}

func TestPreviousDataAndCallbackIsolation(t *testing.T) {
	type data struct {
		Values map[string]int
		List   []string
	}
	type item = rollout.State[string, data]
	type update = jsonstore.Change[string, data]
	raw, err := jsonstore.Marshal(item{RunID: runID, Data: data{Values: map[string]int{"count": 1}, List: []string{"before"}}})
	if err != nil {
		t.Fatal(err)
	}
	var saved []byte
	var store *jsonstore.Store[string, data]
	var called bool
	store, err = jsonstore.New(jsonstore.Config[string, data]{
		Load: func(context.Context) (jsonstore.Snapshot, jsonstore.Save[string, data], error) {
			snap := jsonstore.Snapshot{Raw: raw, Revision: 10}
			if saved != nil {
				snap = jsonstore.Snapshot{Raw: saved, Revision: 20}
			}
			return snap, func(_ context.Context, c update, _ func(context.Context) error) (uint64, error) {
				prev, e := c.Prev()
				if e != nil || prev.Data.Values["count"] != 1 || prev.Data.List[0] != "before" {
					t.Fatal(prev, e)
				}
				saved = append([]byte(nil), c.Raw...)
				return 20, nil
			}, nil
		},
		OnCommit: func(ctx context.Context, c update) {
			called = true
			clear(c.Raw)
			latest, e := store.Latest()
			if e != nil || latest.Data.Values["count"] != 2 {
				t.Fatal(latest, e)
			}
			loaded, _, e := store.Load(ctx)
			if e != nil || loaded.Data.List[0] != "after" {
				t.Fatal(loaded, e)
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	next, commit, err := store.Load(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	clear(raw)
	next.Data.Values["count"] = 2
	next.Data.List[0] = "after"
	if latest, e := store.Latest(); e != nil || latest.Data.Values["count"] != 1 {
		t.Fatal(latest, e)
	}
	if err = commit(t.Context(), next, nil); err != nil || !called {
		t.Fatal(err, called)
	}
}
