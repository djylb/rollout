package rollout_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/rollout"
	"github.com/djylb/timeshim"
)

const (
	installAction = "install"
	precheckCall  = "precheck"
	applyCall     = "apply"
)

type state = rollout.State[string, int]
type result = rollout.Result
type hooks = rollout.Hooks[string, int]
type engine = rollout.Engine[string, int]

// draftKey carries the journal's draft log to a Write, as a store passes its
// business transaction.
type draftKey struct{}

func draft(ctx context.Context) *[]string {
	return ctx.Value(draftKey{}).(*[]string) //nolint:forcetypeassert // Only journal sets it.
}

var errRefused = errors.New("write refused")

// Journal is a single slot with a transactional business log. Encoding the
// checkpoint also exercises recovery without retaining process-local pointers.
type journal struct {
	mu     sync.Mutex
	raw    []byte
	log    []string
	rev    int
	refuse bool
}

func (j *journal) Load(_ context.Context) (state, rollout.Commit[string, int], error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	var s state
	if j.raw != nil {
		if err := json.Unmarshal(j.raw, &s); err != nil {
			return s, nil, err
		}
	}
	rev := j.rev
	return s, func(ctx context.Context, next state, write func(context.Context) error) error {
		j.mu.Lock()
		defer j.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return err
		}
		if j.rev != rev {
			return errRefused
		}
		draft := slices.Clone(j.log)
		if write != nil {
			if err := write(context.WithValue(ctx, draftKey{}, &draft)); err != nil {
				return err
			}
		}
		raw, err := json.Marshal(next)
		if err != nil {
			return err
		}
		if j.refuse {
			return errRefused
		}
		j.raw, j.log, j.rev = raw, draft, j.rev+1
		return nil
	}, nil
}

func record(_ context.Context, s state, _ *int) (result, error) {
	return result{Verdict: rollout.Pass, Write: func(ctx context.Context) error {
		log := draft(ctx)
		*log = append(*log, fmt.Sprintf("%s %s", s.Phase, s.Current().Targets[s.Target]))
		return nil
	}}, nil
}

func pass(context.Context, state, *int) (result, error) { return result{Verdict: rollout.Pass}, nil }

func newEngine(t *testing.T, j *journal, h hooks, o rollout.Config) *engine {
	t.Helper()
	e, err := rollout.New(j, h, o)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func status(ctx context.Context, t *testing.T, e *engine) state {
	t.Helper()
	s, err := e.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func restartStep(ctx context.Context, t *testing.T, newInstance func() *engine, phase rollout.Phase, target int, moved bool) {
	t.Helper()
	e := newInstance()
	got, err := e.Step(ctx)
	s := status(ctx, t, e)
	if got != moved || err != nil || s.Phase != phase || s.Target != target {
		t.Fatalf("step = %v, %v, %+v", got, err, s)
	}
}

func checkRefusal(ctx context.Context, t *testing.T, j *journal, e *engine) {
	t.Helper()
	j.refuse = true
	if _, err := e.Step(ctx); !errors.Is(err, errRefused) || len(j.log) != 0 || status(ctx, t, e).Target != 0 {
		t.Fatal("failed commit escaped", err)
	}
	j.refuse = false
}

func startOnce(ctx context.Context, t *testing.T, e *engine, p rollout.Plan[string]) {
	t.Helper()
	if err := e.Start(ctx, p, 0); err != nil {
		t.Fatal(err)
	}
	if err := e.Start(ctx, p, 0); !errors.Is(err, rollout.ErrActive) {
		t.Fatal(err)
	}
}

func TestRestartAtEveryCheckpoint(t *testing.T) {
	ctx := t.Context()
	j := new(journal)
	clk := timeshim.NewFake(time.Unix(100, 0))
	o := rollout.Config{Clock: clk}
	good := false
	h := hooks{Apply: record, Rollback: record, Sample: func(context.Context, state, *int) (result, error) {
		if good {
			return result{Verdict: rollout.Pass}, nil
		}
		return result{Verdict: rollout.Reject, Reason: "unhealthy"}, nil
	}}
	b := rollout.Batch[string]{Targets: []string{"a", "b"}, Actions: []rollout.Action{{Name: installAction, Scope: rollout.PerTarget}}, Window: time.Minute, OnFailure: rollout.RollbackAndPause, RollbackScope: rollout.PerTarget}
	p := rollout.Plan[string]{Batches: []rollout.Batch[string]{b}, StartAt: clk.Now().Add(time.Hour)}
	e := newEngine(t, j, h, o)
	startOnce(ctx, t, e, p)
	step := func(phase rollout.Phase, target int, moved bool) {
		t.Helper()
		restartStep(ctx, t, func() *engine { return newEngine(t, j, h, o) }, phase, target, moved)
	}
	step(rollout.Precheck, 0, false)
	clk.Advance(time.Hour)
	step(rollout.Applying, 0, true)
	run := status(t.Context(), t, e).RunID
	checkRefusal(ctx, t, j, e)
	step(rollout.Applying, 1, true)
	step(rollout.Observing, 0, true)
	step(rollout.Observing, 0, false)
	clk.Advance(time.Minute)
	step(rollout.RollingBack, 0, true)
	step(rollout.RollingBack, 1, true)
	step(rollout.Paused, 0, true)
	step(rollout.Paused, 0, false)
	if s := status(t.Context(), t, e); s.Reason != "unhealthy" {
		t.Fatal(s)
	}
	if err := e.Advance(ctx); err != nil {
		t.Fatal(err)
	}
	if s := status(t.Context(), t, e); s.RunID != run || s.Attempt != 1 {
		t.Fatal(s)
	}
	good = true
	if err := e.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Minute)
	step(rollout.Done, 0, true)
	step(rollout.Done, 0, false)
	if want := []string{"applying a", "applying b", "rolling_back a", "rolling_back b", "applying a", "applying b"}; !slices.Equal(j.log, want) {
		t.Fatal(j.log)
	}
}

func TestReplayAndAbort(t *testing.T) {
	j := new(journal)
	var keys []rollout.Invocation
	h := hooks{Apply: func(ctx context.Context, s state, d *int) (result, error) {
		keys = append(keys, s.Invocation())
		return record(ctx, s, d)
	}, Sample: pass, Cancel: func(context.Context, state, *int) (result, error) { return result{}, errRefused }}
	e := newEngine(t, j, h, rollout.Config{})
	ctx := t.Context()
	p := rollout.Plan[string]{Batches: []rollout.Batch[string]{{Targets: []string{"a"}}}}
	if err := e.Start(ctx, p, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Step(ctx); err != nil {
		t.Fatal(err)
	}
	j.refuse = true
	if _, err := e.Step(ctx); !errors.Is(err, errRefused) {
		t.Fatal(err)
	}
	j.refuse = false
	if _, err := e.Step(ctx); err != nil || len(keys) != 2 || keys[0] != keys[1] {
		t.Fatal(keys, err)
	}
	if err := e.Abort(ctx); !errors.Is(err, errRefused) || status(t.Context(), t, e).Phase != rollout.Aborting {
		t.Fatal(err)
	}
	h.Cancel = record
	e = newEngine(t, j, h, rollout.Config{})
	if err := e.Poll(ctx); err != nil || status(t.Context(), t, e).Phase != rollout.Aborted {
		t.Fatal(err)
	}
	if err := e.Abort(ctx); err != nil || len(j.log) != 2 {
		t.Fatal(err, j.log)
	}
}

func TestWaitsAndFailurePolicies(t *testing.T) {
	for _, v := range []rollout.Verdict{rollout.Pending, rollout.Hold} {
		clk := timeshim.NewFake(time.Unix(100, 0))
		j := new(journal)
		ready := false
		h := hooks{Apply: func(context.Context, state, *int) (result, error) {
			if ready {
				return result{Verdict: rollout.Pass}, nil
			}
			return result{Verdict: v, Reason: "waiting"}, nil
		}, Sample: func(context.Context, state, *int) (result, error) {
			return result{Verdict: rollout.Pending, Reason: "insufficient samples"}, nil
		}, Rollback: pass}
		e := newEngine(t, j, h, rollout.Config{Clock: clk})
		b := rollout.Batch[string]{Targets: []string{"a"}, Actions: []rollout.Action{{Name: installAction, Timeout: time.Minute, Scope: rollout.PerBatch}}, Window: time.Second, Grace: time.Second, OnFailure: rollout.RollbackAndEnd}
		if err := e.Start(t.Context(), rollout.Plan[string]{Batches: []rollout.Batch[string]{b}}, 0); err != nil {
			t.Fatal(err)
		}
		poll := func(want rollout.Phase) {
			t.Helper()
			if err := e.Poll(t.Context()); err != nil || status(t.Context(), t, e).Phase != want {
				t.Fatal(err, status(t.Context(), t, e))
			}
		}
		poll(rollout.Applying)
		rev := j.rev
		poll(rollout.Applying)
		if j.rev != rev {
			t.Fatal("rewrote unchanged wait")
		}
		clk.Advance(time.Minute)
		if v == rollout.Pending {
			poll(rollout.RolledBack)
			continue
		}
		poll(rollout.Applying)
		ready = true
		poll(rollout.Observing)
		clk.Advance(time.Second)
		poll(rollout.Observing)
		clk.Advance(time.Second)
		poll(rollout.RolledBack)
	}
}

func TestInvalidInputAndPrecheck(t *testing.T) {
	j := new(journal)
	if _, err := rollout.New(j, hooks{}, rollout.Config{}); !errors.Is(err, rollout.ErrInvalid) {
		t.Fatal(err)
	}
	h := hooks{Apply: pass, Sample: pass, Precheck: func(context.Context, state, *int) (result, error) {
		return result{Verdict: rollout.Reject, Reason: "precondition"}, nil
	}}
	e := newEngine(t, j, h, rollout.Config{})
	for _, b := range []rollout.Batch[string]{{}, {Targets: []string{"a"}, Window: -1}, {Targets: []string{"a"}, Actions: []rollout.Action{{}}}, {Targets: []string{"a"}, OnFailure: rollout.RollbackAndEnd}} {
		if err := e.Start(t.Context(), rollout.Plan[string]{Batches: []rollout.Batch[string]{b}}, 0); !errors.Is(err, rollout.ErrInvalid) {
			t.Fatal(err)
		}
	}
	if err := e.Advance(t.Context()); !errors.Is(err, rollout.ErrNotPaused) {
		t.Fatal(err)
	}
	if err := e.Start(t.Context(), rollout.Plan[string]{}, 0); err != nil {
		t.Fatal(err)
	}
	if err := e.Poll(t.Context()); err != nil || status(t.Context(), t, e).Phase != rollout.Done {
		t.Fatal(err)
	}
	p := rollout.Plan[string]{Batches: []rollout.Batch[string]{{Targets: []string{"a"}, OnResume: rollout.SkipBatch}}}
	if err := e.Start(t.Context(), p, 0); err != nil {
		t.Fatal(err)
	}
	if err := e.Poll(t.Context()); err != nil || status(t.Context(), t, e).Phase != rollout.Paused {
		t.Fatal(err)
	}
	if err := e.Advance(t.Context()); err != nil || status(t.Context(), t, e).Phase != rollout.Done {
		t.Fatal(err)
	}
	s := status(t.Context(), t, e)
	s.Phase = rollout.Applying
	s.Batch = -1
	raw, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	j.raw = raw
	if _, err = e.Step(t.Context()); !errors.Is(err, rollout.ErrInvalid) {
		t.Fatal(err)
	}
}

func TestConcurrentRunners(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		j := new(journal)
		clk := timeshim.NewFake(time.Unix(100, 0))
		var enabled bool
		o := rollout.Config{Clock: clk, Enabled: func() bool { return enabled }, OnError: func(err error) {
			if !errors.Is(err, errRefused) {
				t.Error(err)
			}
		}}
		h := hooks{Apply: record, Sample: pass}
		a, b := newEngine(t, j, h, o), newEngine(t, j, h, o)
		if err := a.Start(ctx, rollout.Plan[string]{Batches: []rollout.Batch[string]{{Targets: []string{"a"}}}}, 0); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		for _, e := range []*engine{a, b} {
			wg.Go(func() {
				if err := e.Run(ctx); err != nil {
					t.Error(err)
				}
			})
		}
		synctest.Wait()
		if len(j.log) != 0 {
			t.Fatal("advanced without ownership")
		}
		enabled = true
		a.Wake()
		b.Wake()
		synctest.Wait()
		clk.Advance(time.Second)
		synctest.Wait()
		cancel()
		wg.Wait()
		if clk.Pending() != 0 || len(j.log) != 1 || status(t.Context(), t, a).Phase != rollout.Done {
			t.Fatal(clk.Pending(), j.log)
		}
	})
}

func ExampleEngine() {
	ctx := context.Background()
	j := new(journal)
	e, err := rollout.New(j, hooks{Apply: record, Sample: pass}, rollout.Config{})
	if err != nil {
		panic(err)
	}
	p := rollout.Plan[string]{Batches: []rollout.Batch[string]{{Targets: []string{"canary"}}, {Targets: []string{"stable"}}}}
	if err = e.Start(ctx, p, 0); err != nil {
		panic(err)
	}
	if err = e.Poll(ctx); err != nil {
		panic(err)
	}
	s, err := e.Status(ctx)
	if err != nil {
		panic(err)
	}
	fmt.Println(s.Phase, j.log)
	// Output: done [applying canary applying stable]
}

func TestManualStart(t *testing.T) {
	j := new(journal)
	e := newEngine(t, j, hooks{Apply: record, Sample: pass}, rollout.Config{})
	for _, batches := range [][]rollout.Batch[string]{nil, {{Targets: []string{"a"}}}} {
		p := rollout.Plan[string]{Batches: batches, ManualStart: true}
		if err := e.Start(t.Context(), p, 0); err != nil {
			t.Fatal(err)
		}
		if err := e.Poll(t.Context()); err != nil || status(t.Context(), t, e).Phase != rollout.Awaiting {
			t.Fatal(err)
		}
		if err := e.Advance(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := e.Poll(t.Context()); err != nil || status(t.Context(), t, e).Phase != rollout.Done {
			t.Fatal(err)
		}
	}
}

func TestHookFailureAndCancellation(t *testing.T) {
	j := new(journal)
	h := hooks{Precheck: func(context.Context, state, *int) (result, error) { return result{Verdict: rollout.Skip}, nil }, Apply: record, Sample: pass}
	e := newEngine(t, j, h, rollout.Config{})
	p := rollout.Plan[string]{Batches: []rollout.Batch[string]{{Targets: []string{"a"}}}}
	if err := e.Start(t.Context(), p, 0); err != nil {
		t.Fatal(err)
	}
	if err := e.Poll(t.Context()); err != nil || len(j.log) != 0 {
		t.Fatal(err)
	}
	h.Precheck = nil
	h.Apply = func(context.Context, state, *int) (result, error) {
		return result{Verdict: rollout.Pass, Write: func(ctx context.Context) error { log := draft(ctx); *log = append(*log, "discard"); return errRefused }}, nil
	}
	e = newEngine(t, j, h, rollout.Config{})
	if err := e.Start(t.Context(), p, 0); err != nil {
		t.Fatal(err)
	}
	if err := e.Poll(t.Context()); !errors.Is(err, errRefused) || len(j.log) != 0 || status(t.Context(), t, e).Phase != rollout.Applying {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := e.Abort(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestDispatchLostAcknowledgement(t *testing.T) {
	j := new(journal)
	sent, confirmed := 0, false
	h := hooks{Apply: func(context.Context, state, *int) (result, error) {
		return result{Verdict: rollout.Pass, Dispatch: func(context.Context) error { sent++; j.refuse = true; return nil }}, nil
	}, Confirm: func(context.Context, state, *int) (result, error) {
		if confirmed {
			return result{Verdict: rollout.Pass}, nil
		}
		return result{Verdict: rollout.Pending}, nil
	}, Sample: pass}
	e := newEngine(t, j, h, rollout.Config{})
	if err := e.Start(t.Context(), rollout.Plan[string]{Batches: []rollout.Batch[string]{{Targets: []string{"a"}}}}, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	j.refuse = true
	if _, err := e.Step(t.Context()); !errors.Is(err, errRefused) || sent != 0 {
		t.Fatal("sent before durable intent", err)
	}
	j.refuse = false
	if _, err := e.Step(t.Context()); !errors.Is(err, errRefused) || sent != 1 || !status(t.Context(), t, e).InFlight {
		t.Fatal("lost intent", err)
	}
	j.refuse = false
	e = newEngine(t, j, h, rollout.Config{})
	if err := e.Poll(t.Context()); err != nil || sent != 1 || !status(t.Context(), t, e).InFlight {
		t.Fatal(err)
	}
	confirmed = true
	if err := e.Poll(t.Context()); err != nil || sent != 1 || status(t.Context(), t, e).Phase != rollout.Done {
		t.Fatal(err)
	}
}

func ExampleEngine_Advance() {
	ctx := context.Background()
	j := new(journal)
	h := hooks{Apply: record, Sample: pass}
	e, err := rollout.New(j, h, rollout.Config{})
	if err != nil {
		panic(err)
	}
	p := rollout.Plan[string]{ManualStart: true, Batches: []rollout.Batch[string]{{Targets: []string{"stable"}}}}
	if err = e.Start(ctx, p, 0); err != nil {
		panic(err)
	}
	// A different process can release the same persisted plan.
	resumed, err := rollout.New(j, h, rollout.Config{})
	if err != nil {
		panic(err)
	}
	if err = resumed.Advance(ctx); err != nil {
		panic(err)
	}
	if err = resumed.Abort(ctx); err != nil {
		panic(err)
	}
	s, err := resumed.Status(ctx)
	if err != nil {
		panic(err)
	}
	fmt.Println(s.Phase, len(j.log))
	// Output: aborted 0
}

func TestStatusDuringApply(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	j := new(journal)
	var e *engine
	h := hooks{Sample: pass, Apply: func(ctx context.Context, s state, _ *int) (result, error) {
		committed, err := e.Status(ctx)
		if err != nil {
			return result{}, err
		}
		if committed.Invocation() != s.Invocation() {
			t.Fatal(committed, s)
		}
		return result{Verdict: rollout.Pass}, nil
	}}
	e = newEngine(t, j, h, rollout.Config{})
	if err := e.Start(ctx, rollout.Plan[string]{Batches: []rollout.Batch[string]{{Targets: []string{"a"}}}}, 0); err != nil {
		t.Fatal(err)
	}
	if err := e.Poll(ctx); err != nil {
		t.Fatal(err)
	}
}

// A paused batch with OnResume: Retry restarts from its precheck, so the
// hooks of the batch run again in order instead of continuing where it stopped.
func TestResumeRetryRestartsFromPrecheck(t *testing.T) {
	ctx := t.Context()
	j := new(journal)
	var calls []string
	prechecks := 0
	h := hooks{
		Precheck: func(context.Context, state, *int) (result, error) {
			prechecks++
			calls = append(calls, precheckCall)
			if prechecks == 1 {
				return result{Verdict: rollout.Reject, Reason: "not ready"}, nil
			}
			return result{Verdict: rollout.Pass}, nil
		},
		Apply: func(context.Context, state, *int) (result, error) {
			calls = append(calls, applyCall)
			return result{Verdict: rollout.Pass}, nil
		},
		Sample: pass,
	}
	e := newEngine(t, j, h, rollout.Config{})
	b := rollout.Batch[string]{Targets: []string{"a"}, Actions: []rollout.Action{{Name: installAction, Scope: rollout.PerBatch}}, OnResume: rollout.Retry}
	if err := e.Start(ctx, rollout.Plan[string]{Batches: []rollout.Batch[string]{b}}, 0); err != nil {
		t.Fatal(err)
	}
	if err := e.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	paused := status(ctx, t, e)
	if paused.Phase != rollout.Paused || !slices.Equal(calls, []string{precheckCall}) {
		t.Fatalf("after a rejected precheck: %+v, calls %v", paused, calls)
	}
	if err := e.Advance(ctx); err != nil {
		t.Fatal(err)
	}
	resumed := status(ctx, t, e)
	if resumed.Phase != rollout.Precheck || resumed.Batch != paused.Batch || resumed.Attempt != paused.Attempt+1 {
		t.Fatalf("resume must re-enter the same batch at its precheck with a new attempt: %+v after %+v", resumed, paused)
	}
	if len(calls) != 1 {
		t.Fatalf("Advance ran hooks itself: %v", calls)
	}
	for range 10 {
		if status(ctx, t, e).Phase == rollout.Done {
			break
		}
		if err := e.Poll(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if status(ctx, t, e).Phase != rollout.Done || !slices.Equal(calls, []string{precheckCall, precheckCall, applyCall}) {
		t.Fatalf("final %+v, calls %v: want the precheck again before the apply", status(ctx, t, e), calls)
	}
}

func TestInvalidCheckpoint(t *testing.T) {
	b := rollout.Batch[string]{Targets: []string{"a", "b"}, Actions: []rollout.Action{{Name: installAction}, {Name: "publish"}}}
	p := rollout.Plan[string]{Batches: []rollout.Batch[string]{b}}
	for _, s := range []state{
		{Phase: rollout.Applying, Target: 1},
		{Phase: rollout.Observing},
		{Phase: rollout.RollingBack},
		{Phase: rollout.Precheck, Action: 1},
		{Phase: rollout.Aborting, Batch: 1},
		{Phase: rollout.Awaiting, Batch: 1},
		{Phase: rollout.Paused, InFlight: true},
		{Phase: rollout.Done},
	} {
		s.Plan, s.RunID = p, "run"
		raw, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		e := newEngine(t, &journal{raw: raw}, hooks{Apply: pass, Sample: pass}, rollout.Config{})
		if _, err = e.Step(t.Context()); !errors.Is(err, rollout.ErrInvalid) {
			t.Errorf("accepted %+v: %v", s.Invocation(), err)
		}
	}
}

func TestStartAfterRollbackHookRetired(t *testing.T) {
	ctx := t.Context()
	j := new(journal)
	e := newEngine(t, j, hooks{Apply: pass, Sample: pass, Rollback: pass}, rollout.Config{})
	startOnce(ctx, t, e, rollout.Plan[string]{Batches: []rollout.Batch[string]{{Targets: []string{"a"}, OnFailure: rollout.RollbackAndEnd}}})
	if err := e.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	e = newEngine(t, j, hooks{Apply: pass, Sample: pass}, rollout.Config{})
	if err := e.Start(ctx, rollout.Plan[string]{}, 0); err != nil {
		t.Fatal(err)
	}
}

func TestPollRechecksOwnershipWhenUnblocked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		entered, resume := make(chan struct{}), make(chan struct{})
		j := new(journal)
		enabled := true
		e := newEngine(t, j, hooks{
			Precheck: func(context.Context, state, *int) (result, error) {
				close(entered)
				<-resume
				return result{Verdict: rollout.Pass}, nil
			},
			Apply: record, Sample: pass,
		}, rollout.Config{Enabled: func() bool { return enabled }})
		startOnce(ctx, t, e, rollout.Plan[string]{Batches: []rollout.Batch[string]{{Targets: []string{"a"}}}})
		go func() {
			if _, err := e.Step(ctx); err != nil {
				t.Error(err)
			}
		}()
		<-entered
		go func() {
			if err := e.Poll(ctx); err != nil {
				t.Error(err)
			}
		}()
		synctest.Wait()
		enabled = false
		close(resume)
		synctest.Wait()
		if len(j.log) != 0 {
			t.Fatal("applied after losing ownership")
		}
	})
}

type cancelOnLoad struct {
	*journal
	cancel context.CancelFunc
}

func (j cancelOnLoad) Load(ctx context.Context) (state, rollout.Commit[string, int], error) {
	s, commit, err := j.journal.Load(ctx)
	j.cancel()
	return s, commit, err
}

func TestCancellationBeforeHook(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	j := new(journal)
	h := hooks{Apply: pass, Sample: pass, Precheck: func(context.Context, state, *int) (result, error) {
		t.Error("precheck after cancellation")
		return result{Verdict: rollout.Pass}, nil
	}}
	startOnce(ctx, t, newEngine(t, j, h, rollout.Config{}), rollout.Plan[string]{Batches: []rollout.Batch[string]{{Targets: []string{"a"}}}})
	e, err := rollout.New(cancelOnLoad{journal: j, cancel: cancel}, h, rollout.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.Step(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestAttemptExhausted(t *testing.T) {
	s := state{RunID: "run", Phase: rollout.Paused, Attempt: ^uint64(0),
		Plan: rollout.Plan[string]{Batches: []rollout.Batch[string]{{Targets: []string{"a"}}}}}
	raw, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	j := &journal{raw: raw}
	e := newEngine(t, j, hooks{Apply: pass, Sample: pass}, rollout.Config{})
	if err = e.Advance(t.Context()); !errors.Is(err, rollout.ErrInvalid) || j.rev != 0 {
		t.Fatal(err, j.rev)
	}
}
