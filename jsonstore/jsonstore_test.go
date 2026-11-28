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
	rev int
}

func (r *slot) load(_ context.Context) ([]byte, jsonstore.Save[string, int], error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rev := r.rev
	return r.raw, func(ctx context.Context, c change, write func(context.Context) error) error {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.rev != rev {
			return errStale
		}
		if write != nil {
			if err := write(ctx); err != nil {
				return err
			}
		}
		r.raw, r.rev = c.Raw, r.rev+1
		return nil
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
	s, err := jsonstore.New(jsonstore.Config[string, int]{Load: func(context.Context) ([]byte, jsonstore.Save[string, int], error) { return nil, nil, nil }})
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
	if string(r.raw) != golden || len(seen) != 1 || seen[0].Prev.RunID != "" || seen[0].Next.RunID != runID || string(seen[0].Raw) != golden {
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
	var row []byte // the application's storage for one slot
	store, err := jsonstore.New(jsonstore.Config[string, string]{
		Load: func(context.Context) ([]byte, jsonstore.Save[string, string], error) {
			return row, func(_ context.Context, c jsonstore.Change[string, string], _ func(context.Context) error) error {
				row = c.Raw // a real store compares its revision and runs write in one transaction
				return nil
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
