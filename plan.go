// Package rollout drives restartable, transactionally checkpointed batch releases.
package rollout

import (
	"errors"
	"fmt"
	"time"
)

// Phase names a durable checkpoint. Values are stable snake_case strings
// of the constant names.
type Phase string

// Idle is the zero phase: there is no run.
const Idle Phase = ""

// Phases of a run, in the order a run passes through them.
const (
	Awaiting    Phase = "awaiting" // Advance releases a manually started plan.
	Precheck    Phase = "precheck"
	Applying    Phase = "applying"
	Observing   Phase = "observing"
	Paused      Phase = "paused"
	RollingBack Phase = "rolling_back"
	Aborting    Phase = "aborting"
)

// Terminal phases. A new run may start from any of them.
const (
	Aborted    Phase = "aborted"
	RolledBack Phase = "rolled_back"
	Done       Phase = "done"
)

// Active reports whether the run still owns its slot, including a paused run.
func (p Phase) Active() bool {
	return p != Idle && p != Aborted && p != RolledBack && p != Done
}

// FailurePolicy determines how a rejected action or gate is handled.
// Precheck rejection always pauses before any action.
type FailurePolicy uint8

// Failure handling policies for a batch.
const (
	Pause FailurePolicy = iota
	RollbackAndPause
	RollbackAndEnd
)

// Scope sets how often a step is invoked and checkpointed.
type Scope uint8

// Step scopes.
const (
	// PerBatch invokes the step once for the whole batch.
	PerBatch Scope = iota
	// PerTarget invokes and checkpoints the step for each target in order;
	// State.Target selects the current one.
	PerTarget
)

// ResumePolicy determines what Advance does with a paused batch.
type ResumePolicy uint8

// Resume policies for a batch.
const (
	// Retry runs the paused batch again from its precheck.
	Retry ResumePolicy = iota
	// SkipBatch records operator acceptance and proceeds to the next batch.
	SkipBatch
)

// Action is an ordered command. Timeout bounds Pending results; zero allows
// waiting indefinitely.
type Action struct {
	Name    string
	Timeout time.Duration
	Scope   Scope
}

// Batch describes one independently gated group. With no Actions, the engine
// invokes Apply once for the group. Window starts after all actions finish.
// Grace allows a pending health sample additional time after Window.
// RollbackScope sets how the Rollback hook is invoked.
type Batch[T any] struct {
	Name          string
	Targets       []T
	Actions       []Action
	Window        time.Duration
	Grace         time.Duration
	OnFailure     FailurePolicy
	OnResume      ResumePolicy
	RollbackScope Scope
}

// Plan executes batches in order. StartAt optionally defers the first precheck.
// An empty plan completes without invoking callbacks.
type Plan[T any] struct {
	ManualStart bool
	Batches     []Batch[T]
	StartAt     time.Time
}

// Errors that a caller can distinguish with errors.Is.
var (
	ErrCleanup   = errors.New("rollout: cleanup failed")
	ErrActive    = errors.New("rollout: run already active")
	ErrNotPaused = errors.New("rollout: run is not paused")
	ErrInvalid   = errors.New("rollout: invalid argument")
)

// Validate checks the plan without invoking any hooks.
func (p Plan[T]) Validate() error {
	for i, b := range p.Batches {
		if len(b.Targets) == 0 || b.Window < 0 || b.Grace < 0 || b.OnFailure > RollbackAndEnd || b.OnResume > SkipBatch || b.RollbackScope > PerTarget {
			return fmt.Errorf("%w: batch %d", ErrInvalid, i)
		}
		for j, a := range b.Actions {
			if a.Name == "" || a.Timeout < 0 || a.Scope > PerTarget {
				return fmt.Errorf("%w: batch %d action %d", ErrInvalid, i, j)
			}
		}
	}
	return nil
}

// State is the durable record for one slot. RunID, Attempt, Batch, Phase,
// Action and Target together identify a replayable invocation. Only an
// explicit resume increments Attempt. Data carries application checkpoints.
type State[T, D any] struct {
	// InFlight marks a dispatched command whose acknowledgement is outstanding.
	InFlight              bool
	Plan                  Plan[T]
	Data                  D
	RunID                 string
	Phase                 Phase
	Reason                string
	Started, Since        time.Time
	Attempt               uint64
	Batch, Action, Target int
}

// Invocation is a comparable command identity for receipts and deduplication.
type Invocation struct {
	RunID                 string
	Phase                 Phase
	Attempt               uint64
	Batch, Action, Target int
}

// Invocation returns the identity shared by a command and its confirmation.
func (s *State[T, D]) Invocation() Invocation {
	return Invocation{RunID: s.RunID, Phase: s.Phase, Attempt: s.Attempt, Batch: s.Batch, Action: s.Action, Target: s.Target}
}

// Current returns the active batch, or the zero batch after the final gate.
func (s *State[T, D]) Current() Batch[T] {
	if s.Batch < 0 || s.Batch >= len(s.Plan.Batches) {
		return Batch[T]{}
	}
	return s.Plan.Batches[s.Batch]
}

// Command returns the current apply action (its name defaults to "apply").
func (s *State[T, D]) Command() Action {
	b := s.Current()
	if len(b.Actions) == 0 {
		return Action{Name: "apply"}
	}
	if s.Action < 0 || s.Action >= len(b.Actions) {
		return Action{}
	}
	return b.Actions[s.Action]
}

// validCursor checks that a checkpoint can identify a step in its phase.
// In particular, a batch step cannot resume halfway through the target list.
func (s *State[T, D]) validCursor() bool {
	if s.RunID == "" || (s.InFlight && s.Phase != Applying && s.Phase != RollingBack) {
		return false
	}
	start := s.Batch == 0 && s.Action == 0 && s.Target == 0
	switch s.Phase {
	case Awaiting:
		return start && s.Plan.ManualStart
	case Done:
		return s.Batch == len(s.Plan.Batches) && s.Action == 0 && s.Target == 0
	default:
		if len(s.Plan.Batches) == 0 {
			return start && (s.Phase == Precheck || s.Phase == Aborting || s.Phase == Aborted)
		}
		return s.validBatchCursor()
	}
}

func (s *State[T, D]) validBatchCursor() bool {
	b := s.Current()
	if s.Action < 0 || s.Action >= max(1, len(b.Actions)) || s.Target < 0 || s.Target >= len(b.Targets) {
		return false
	}
	switch s.Phase {
	case Precheck:
		return s.Action == 0 && s.Target == 0
	case Applying:
		return s.Target == 0 || s.Command().Scope == PerTarget
	case Observing:
		return s.Action == max(0, len(b.Actions)-1) && s.Target == 0
	case RollingBack:
		return b.OnFailure != Pause && (s.Target == 0 || b.RollbackScope == PerTarget)
	case RolledBack:
		return b.OnFailure == RollbackAndEnd && s.Target == 0
	case Paused, Aborting, Aborted:
		return s.Target == 0
	default:
		return false
	}
}
