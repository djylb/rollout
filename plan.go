// Package rollout drives restartable, transactionally checkpointed batch releases.
package rollout

import (
	"errors"
	"fmt"
	"time"
)

// Phase names a durable checkpoint. The zero phase means there is no run.
type Phase string

// Durable phase values.
const (
	Awaiting    Phase = "awaiting" // Advance releases a manually started plan.
	Idle        Phase = ""
	Precheck    Phase = "precheck"
	Applying    Phase = "apply"
	Observing   Phase = "observe"
	Paused      Phase = "paused"
	RollingBack Phase = "rollback"
	Aborting    Phase = "aborting"
	Aborted     Phase = "aborted"
	RolledBack  Phase = "rolled_back"
	Done        Phase = "done"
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

// Action is an ordered command. PerTarget checkpoints each target separately.
// Timeout bounds Pending results; zero allows waiting indefinitely.
type Action struct {
	Name      string
	Timeout   time.Duration
	PerTarget bool
}

// Batch describes one independently gated group. With no Actions, the engine
// invokes Apply once for the group. Window starts after all actions finish.
// Grace allows a pending health sample additional time after Window.
type Batch[T any] struct {
	Name              string
	Targets           []T
	Actions           []Action
	Window            time.Duration
	Grace             time.Duration
	OnFailure         FailurePolicy
	SkipOnResume      bool
	RollbackPerTarget bool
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
	ErrCleanup   = errors.New("rollout cleanup failed")
	ErrActive    = errors.New("rollout already active")
	ErrNotPaused = errors.New("rollout is not paused")
	ErrInvalid   = errors.New("invalid rollout")
)

// Validate checks the plan without invoking any hooks.
func (p Plan[T]) Validate() error {
	for i, b := range p.Batches {
		if len(b.Targets) == 0 || b.Window < 0 || b.Grace < 0 || b.OnFailure > RollbackAndEnd {
			return fmt.Errorf("%w: batch %d", ErrInvalid, i)
		}
		for j, a := range b.Actions {
			if a.Name == "" || a.Timeout < 0 {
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
func (s State[T, D]) Invocation() Invocation {
	return Invocation{RunID: s.RunID, Phase: s.Phase, Attempt: s.Attempt, Batch: s.Batch, Action: s.Action, Target: s.Target}
}

// Current returns the active batch, or the zero batch after the final gate.
func (s State[T, D]) Current() Batch[T] {
	if s.Batch < 0 || s.Batch >= len(s.Plan.Batches) {
		return Batch[T]{}
	}
	return s.Plan.Batches[s.Batch]
}

// Command returns the current apply action (its name defaults to "apply").
func (s State[T, D]) Command() Action {
	b := s.Current()
	if len(b.Actions) == 0 {
		return Action{Name: "apply"}
	}
	if s.Action < 0 || s.Action >= len(b.Actions) {
		return Action{}
	}
	return b.Actions[s.Action]
}
