package rollout

import (
	"context"
	"crypto/rand"
	"fmt"
	"math"
	"time"

	"github.com/djylb/timeshim"
)

// Commit atomically compares the revision read by Load, invokes write (if
// non-nil) inside the business transaction, and replaces the checkpoint.
// The store passes write a context from which the application's own code
// reaches that transaction (for example a context value the store sets).
// A conflict or write error must leave both the checkpoint and business
// data unchanged. Never retry a stale commit against a newer revision.
type Commit[T, D any] func(ctx context.Context, next State[T, D], write func(context.Context) error) error

// Store supplies detached snapshots and supports concurrent reads and commits.
// An empty slot loads the zero state and
// a create-only commit. Load must not retain locks or resources after return.
type Store[T, D any] interface {
	Load(ctx context.Context) (State[T, D], Commit[T, D], error)
}

// Verdict is the outcome of a hook. The zero value is invalid.
type Verdict uint8

// Hook outcomes. Rejection applies the batch failure policy.
const (
	Pass Verdict = iota + 1
	Reject
	Pending
	// Hold waits for an external prerequisite without an action timeout.
	Hold
	// Skip is valid only during precheck and skips the entire batch.
	Skip
)

// Result includes diagnostics and an optional transactional write. Changed
// persists an updated Data even when a pending sample stays in the same phase.
type Result struct {
	// Dispatch issues a non-transactional command after its intent commits.
	// Return it with Pass during apply or rollback. A lost acknowledgement
	// invokes Confirm on subsequent steps instead of issuing the command again.
	Dispatch func(context.Context) error
	// Write runs inside the commit's business transaction; see Commit.
	Write   func(context.Context) error
	Reason  string
	Verdict Verdict
	Changed bool
}

// Hook reads an immutable checkpoint and may update application data through
// data. An error requests a retry from the same checkpoint. Side effects
// outside Write must be idempotent under the invocation identity in State.
type Hook[T, D any] func(ctx context.Context, state State[T, D], data *D) (Result, error)

// Hooks binds business operations. Apply and Sample are required. Rollback
// is required by plans selecting a rollback policy. Cancel cleans up an
// explicitly aborted run. Skipped optional callbacks act as Pass.
type Hooks[T, D any] struct {
	Precheck, Apply, Sample, Rollback, Cancel, Confirm Hook[T, D]
}

// Config controls polling. The defaults are real time and a one-second
// interval.
type Config struct {
	Clock    timeshim.Clock
	Interval time.Duration
	// Enabled reports whether this process may drive the slot now, such as
	// while it holds the writable primary role. Poll (and so Run) checks it
	// before every step and stops stepping while it is false. Like hooks,
	// Enabled may call Status or Wake but must not drive the same engine. Start,
	// Advance, Abort and Step do not consult it. nil means always enabled.
	Enabled func() bool
	// OnIdle runs in Poll instead of stepping while Enabled is false, for
	// example to refresh a cached Status.
	OnIdle func(context.Context) error
	// OnError receives retryable poll errors from Run; nil makes Run return
	// the first one.
	OnError func(error)
}

// Engine drives one durable slot. Public operations may be called concurrently.
type Engine[T, D any] struct {
	store      Store[T, D]
	hooks      Hooks[T, D]
	cfg        Config
	lock, wake chan struct{}
}

// New constructs an engine. Ownership changes between processes are arbitrated
// by Store, and external actions use the durable invocation identity.
func New[T, D any](store Store[T, D], hooks Hooks[T, D], cfg Config) (*Engine[T, D], error) {
	if store == nil || hooks.Apply == nil || hooks.Sample == nil || cfg.Interval < 0 {
		return nil, fmt.Errorf("%w: store, apply, sample and nonnegative interval required", ErrInvalid)
	}
	cfg.Clock = timeshim.Or(cfg.Clock)
	if cfg.Interval == 0 {
		cfg.Interval = time.Second
	}
	return &Engine[T, D]{store: store, hooks: hooks, cfg: cfg, lock: make(chan struct{}, 1), wake: make(chan struct{}, 1)}, nil
}

func (e *Engine[T, D]) acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case e.lock <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *Engine[T, D]) release() { <-e.lock }

func (e *Engine[T, D]) load(ctx context.Context) (State[T, D], Commit[T, D], error) {
	s, commit, err := e.store.Load(ctx)
	if err != nil {
		return s, nil, err
	}
	if err = ctx.Err(); err != nil {
		return s, nil, err
	}
	if commit == nil {
		return s, nil, fmt.Errorf("%w: missing commit", ErrInvalid)
	}
	if s.Phase == Idle && s.RunID == "" {
		return s, commit, nil
	}
	if !s.validCursor() {
		return s, nil, fmt.Errorf("%w: checkpoint cursor", ErrInvalid)
	}
	if err = s.Plan.Validate(); err != nil {
		return s, nil, err
	}
	if s.Phase.Active() {
		if err = e.checkHooks(s.Plan); err != nil {
			return s, nil, err
		}
	}
	return s, commit, nil
}

func (e *Engine[T, D]) checkHooks(p Plan[T]) error {
	for _, b := range p.Batches {
		if b.OnFailure != Pause && e.hooks.Rollback == nil {
			return fmt.Errorf("%w: rollback hook required", ErrInvalid)
		}
	}
	return nil
}

// Status loads the latest committed checkpoint, including while a hook is
// running. A hook may call Status or Wake on its engine.
func (e *Engine[T, D]) Status(ctx context.Context) (State[T, D], error) {
	if err := ctx.Err(); err != nil {
		return State[T, D]{}, err
	}
	s, _, err := e.load(ctx)
	return s, err
}

// Start persists a fresh run before any hook fires.
func (e *Engine[T, D]) Start(ctx context.Context, p Plan[T], data D) error {
	if err := p.Validate(); err != nil {
		return err
	}
	if err := e.checkHooks(p); err != nil {
		return err
	}
	if err := e.acquire(ctx); err != nil {
		return err
	}
	defer e.release()
	s, commit, err := e.load(ctx)
	if err != nil {
		return err
	}
	if s.Phase.Active() {
		return ErrActive
	}
	now := e.cfg.Clock.Now()
	s = State[T, D]{Plan: p, Data: data, RunID: rand.Text(), Started: now, Since: now, Phase: Precheck}
	if p.ManualStart {
		s.Phase = Awaiting
	}
	if err = commit(ctx, s, nil); err == nil {
		e.Wake()
	}
	return err
}

func (s *State[T, D]) enter(p Phase, now time.Time) {
	s.Phase, s.Since, s.Target, s.InFlight = p, now, 0, false
}

func (s *State[T, D]) next(now time.Time) {
	s.Batch++
	s.Action, s.Reason = 0, ""
	if s.Batch == len(s.Plan.Batches) {
		s.enter(Done, now)
	} else {
		s.enter(Precheck, now)
	}
}

// Advance explicitly releases a manual start or a paused run. A paused batch
// is retried unless its OnResume is SkipBatch.
func (e *Engine[T, D]) Advance(ctx context.Context) error {
	if err := e.acquire(ctx); err != nil {
		return err
	}
	defer e.release()
	s, commit, err := e.load(ctx)
	if err != nil {
		return err
	}
	if s.Phase != Paused && s.Phase != Awaiting {
		return ErrNotPaused
	}
	now := e.cfg.Clock.Now()
	if s.Phase == Paused {
		if s.Attempt == math.MaxUint64 {
			return fmt.Errorf("%w: attempt counter exhausted", ErrInvalid)
		}
		s.Attempt++
	}
	s.Action, s.Reason = 0, ""
	if s.Phase == Paused && s.Current().OnResume == SkipBatch {
		s.next(now)
	} else {
		s.enter(Precheck, now)
	}
	if err = commit(ctx, s, nil); err == nil {
		e.Wake()
	}
	return err
}

// Abort records cancellation intent before running cleanup. Failed cleanup
// remains eligible for retry by Abort, Step or Run. Terminal runs are untouched.
func (e *Engine[T, D]) Abort(ctx context.Context) error {
	if err := e.acquire(ctx); err != nil {
		return err
	}
	defer e.release()
	s, commit, err := e.load(ctx)
	if err != nil || !s.Phase.Active() {
		return err
	}
	if s.Phase != Aborting {
		s.enter(Aborting, e.cfg.Clock.Now())
		s.Reason = "aborted"
		if err = commit(ctx, s, nil); err != nil {
			return err
		}
	}
	_, err = e.step(ctx, s.RunID)
	return err
}

// Step executes one hook or confirms its dispatch receipt. True means another step can
// be attempted immediately. Waits never shorten the observation window.
func (e *Engine[T, D]) Step(ctx context.Context) (bool, error) {
	if err := e.acquire(ctx); err != nil {
		return false, err
	}
	defer e.release()
	return e.step(ctx, "")
}

func (e *Engine[T, D]) step(ctx context.Context, abortID string) (bool, error) {
	s, commit, err := e.load(ctx)
	if err != nil {
		return false, err
	}
	if abortID != "" && (s.RunID != abortID || s.Phase != Aborting) {
		return false, nil
	}
	now := e.cfg.Clock.Now()
	b := s.Current()
	var hook Hook[T, D]
	switch s.Phase {
	case Precheck:
		if now.Before(s.Plan.StartAt) {
			return false, nil
		}
		if len(s.Plan.Batches) == 0 {
			s.enter(Done, now)
			return false, commit(ctx, s, nil)
		}
		hook = e.hooks.Precheck
	case Applying:
		hook = e.hooks.Apply
	case Observing:
		if now.Sub(s.Since) < b.Window {
			return false, nil
		}
		hook = e.hooks.Sample
	case RollingBack:
		hook = e.hooks.Rollback
	case Aborting:
		hook = e.hooks.Cancel
	default:
		return false, nil
	}
	if s.InFlight {
		if e.hooks.Confirm == nil || s.Phase != Applying && s.Phase != RollingBack {
			return false, fmt.Errorf("%w: unresolved dispatch requires confirmation", ErrInvalid)
		}
		hook = e.hooks.Confirm
	}
	return e.invoke(ctx, s, commit, hook)
}

func (e *Engine[T, D]) invoke(ctx context.Context, s State[T, D], commit Commit[T, D], hook Hook[T, D]) (bool, error) {
	var err error
	result := Result{Verdict: Pass}
	if hook != nil {
		result, err = hook(ctx, s, &s.Data)
		if err != nil {
			return false, err
		}
	}
	if err = ctx.Err(); err != nil {
		return false, err
	}
	if result.Dispatch != nil {
		return e.dispatch(ctx, s, commit, result)
	}
	now := e.cfg.Clock.Now()
	moved, save, err := s.decide(now, result.Verdict, result.Reason, result.Changed || result.Write != nil)
	if err != nil || !save {
		return false, err
	}
	if err = commit(ctx, s, result.Write); err != nil {
		return false, err
	}
	return moved, nil
}

// dispatch commits intent before touching the receiver. A fresh revision is
// required to acknowledge the same invocation after a takeover or abort.
func (e *Engine[T, D]) dispatch(ctx context.Context, s State[T, D], commit Commit[T, D], r Result) (bool, error) {
	if s.InFlight || e.hooks.Confirm == nil || r.Verdict != Pass || s.Phase != Applying && s.Phase != RollingBack {
		return false, fmt.Errorf("%w: dispatch requires apply or rollback, Pass and Confirm", ErrInvalid)
	}
	s.InFlight = true
	if err := commit(ctx, s, r.Write); err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := r.Dispatch(ctx); err != nil {
		return false, err
	}
	current, ack, err := e.load(ctx)
	if err != nil {
		return false, err
	}
	if !current.InFlight || s.Invocation() != current.Invocation() {
		return false, nil
	}
	current.accept(e.cfg.Clock.Now())
	if err = ack(ctx, current, nil); err != nil {
		return false, err
	}
	return true, nil
}

func (s *State[T, D]) accept(now time.Time) {
	s.InFlight = false
	b := s.Current()
	switch s.Phase {
	case Precheck:
		s.enter(Applying, now)
	case Applying:
		if s.Command().Scope == PerTarget && s.Target+1 < len(b.Targets) {
			s.Target++
			break
		}
		if s.Action+1 < len(b.Actions) {
			s.Action++
			s.enter(Applying, now)
		} else {
			s.enter(Observing, now)
		}
	case Observing:
		s.next(now)
	case RollingBack:
		if b.RollbackScope == PerTarget && s.Target+1 < len(b.Targets) {
			s.Target++
			break
		}
		if b.OnFailure == RollbackAndEnd {
			s.enter(RolledBack, now)
		} else {
			s.enter(Paused, now)
		}
	case Aborting:
		s.enter(Aborted, now)
	default:
		return
	}
	if s.Phase != Paused && s.Phase != RollingBack && s.Phase != RolledBack && s.Phase != Aborted {
		s.Reason = ""
	}
}

func (s *State[T, D]) decide(now time.Time, v Verdict, reason string, changed bool) (bool, bool, error) {
	b := s.Current()
	switch v {
	case Pass:
		s.accept(now)
	case Skip:
		if s.Phase != Precheck {
			return false, false, fmt.Errorf("%w: skip outside precheck", ErrInvalid)
		}
		s.next(now)
	case Pending, Hold:
		elapsed := now.Sub(s.Since)
		expired := s.Phase == Observing && elapsed >= b.Window && elapsed-b.Window >= b.Grace
		timeout := s.Command().Timeout
		expired = expired || s.Phase == Applying && v == Pending && timeout > 0 && elapsed >= timeout
		if !expired {
			// Cleanup retains the original rejection reason.
			if s.Phase == RollingBack || s.Phase == Aborting {
				return false, changed, nil
			}
			dirty := changed || s.Reason != reason
			s.Reason = reason
			return false, dirty, nil
		}
		fallthrough
	case Reject:
		if s.Phase == RollingBack || s.Phase == Aborting {
			return false, false, fmt.Errorf("%w: cleanup rejected: %s", ErrCleanup, reason)
		}
		s.Reason = reason
		if s.Phase == Precheck || b.OnFailure == Pause {
			s.enter(Paused, now)
		} else {
			s.enter(RollingBack, now)
		}
	default:
		return false, false, fmt.Errorf("%w: unknown verdict %d", ErrInvalid, v)
	}
	return true, true, nil
}

// Poll advances until the run needs time, input or operator intervention.
func (e *Engine[T, D]) Poll(ctx context.Context) error {
	for {
		moved, idle, err := e.pollStep(ctx)
		if idle {
			if e.cfg.OnIdle != nil {
				return e.cfg.OnIdle(ctx)
			}
			return nil
		}
		if err != nil || !moved {
			return err
		}
	}
}

// Check ownership after waiting for other operations on this engine.
func (e *Engine[T, D]) pollStep(ctx context.Context) (bool, bool, error) {
	if err := e.acquire(ctx); err != nil {
		return false, false, err
	}
	defer e.release()
	if e.cfg.Enabled != nil && !e.cfg.Enabled() {
		return false, true, nil
	}
	moved, err := e.step(ctx, "")
	return moved, false, err
}

// Wake coalesces notifications for Run. It never blocks.
func (e *Engine[T, D]) Wake() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

// Run polls on wakes and clock ticks until cancellation. It starts no workers
// and stops its timer before returning.
func (e *Engine[T, D]) Run(ctx context.Context) error {
	t := timeshim.NewTimer(e.cfg.Clock, e.cfg.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-e.wake:
		case <-t.C:
		}
		if ctx.Err() != nil {
			return nil
		}
		if err := e.Poll(ctx); err != nil && ctx.Err() == nil {
			if e.cfg.OnError == nil {
				return err
			}
			e.cfg.OnError(err)
		}
		t.Reset(e.cfg.Interval)
	}
}
