# rollout

Run an ordered release in batches and resume it after a restart. Each batch can have multiple actions, per-target checkpoints, a precheck, an observation window and a health gate. A rejected gate can pause, undo the current batch and pause, or undo it and end the run.

## Starting a release

The application supplies a store for one release slot and callbacks for the business operations. Here a transaction stages a version for every target in a batch. The caller supplies a health sampler that returns Pass, Pending or Reject.

```go
// txKey is how this application's store hands its transaction to Write.
type txKey struct{}

type Tx interface {
    SetVersion(name, version string) error
}

func release(ctx context.Context, store rollout.Store[string, string],
    sample rollout.Hook[string, string]) error {
    apply := func(_ context.Context, s rollout.State[string, string], _ *string) (rollout.Result, error) {
        return rollout.Result{Verdict: rollout.Pass, Write: func(ctx context.Context) error {
            tx := ctx.Value(txKey{}).(Tx)
            for _, name := range s.Current().Targets {
                if err := tx.SetVersion(name, s.Data); err != nil {
                    return err
                }
            }
            return nil
        }}, nil
    }
    engine, err := rollout.New(store, rollout.Hooks[string, string]{
        Apply: apply, Sample: sample,
    }, rollout.Config{})
    if err != nil {
        return err
    }
    plan := rollout.Plan[string]{Batches: []rollout.Batch[string]{
        {Targets: []string{"canary"}, Window: time.Minute},
        {Targets: []string{"east", "west"}, Window: time.Minute},
    }}
    if err := engine.Start(ctx, plan, "2.0"); err != nil {
        return err
    }
    return engine.Run(ctx)
}
```

Construct a fresh engine with the same store and hooks to resume. Call Run to serve the slot until its context ends, Poll to drive it until it needs input, or Step to execute one transition. Status loads a detached checkpoint including the current action, target, time and reason. Advance releases a manual start or a paused batch. Abort records cancellation intent and runs the optional cleanup hook. The [runnable example](engine_test.go) includes a transaction store.

## Checkpoints and side effects

Store.Load returns a private snapshot and a commit function bound to the revision it read. The commit must compare that revision, run the optional business write, persist the new checkpoint and commit them together. The store passes Write a context through which the application reaches its own transaction, so the engine never sees the transaction type. A stale writer or a failed transaction leaves both parts untouched. The empty slot uses a create-only commit. The application owns its storage format and the lifetime of completed records.

For an external command, return Dispatch with Pass and supply a Confirm hook. The engine commits the intent before sending. A missing acknowledgement calls Confirm with the same State.Invocation() key. Confirm can inspect the receiver and report Pass, Pending or Reject. Applications that call a receiver directly inside a hook must make those calls idempotent under the invocation key. A crash can happen after a remote call returns and before its receipt commits. Multiple processes can execute the same unconfirmed hook. Use transactional Write for local effects and fence external writers at the receiver when ownership can change. A hook error leaves its checkpoint eligible for retry. Return Reject for a definitive negative decision. A failed rollback or abort cleanup retains its intent for the next poll.

Plan.StartAt delays execution and ManualStart requires explicit release. Zero Window samples immediately. Zero action Timeout waits indefinitely. Pending at a health gate waits up to Grace after the observation window; Hold exempts an external prerequisite from an action timeout. An action or a batch's RollbackScope set to PerTarget checkpoints that step separately for each target in plan order. Data holds application-specific recovery information and diagnostics. The engine commits changes to Data on transitions, or on a waiting result with Changed set. Hooks must treat the supplied state as read-only and limit mutations to the data argument.

The default failure policy pauses. Advance retries that batch unless its OnResume is SkipBatch, which accepts it and proceeds. The clock, poll interval, ownership predicate (Config.Enabled, checked by Poll and Run before every step) and retry error handler are configurable. Hooks and Enabled may call Status and Wake. They must not drive the same engine recursively. A nil error handler makes Run return a poll error. Cancellation stops the polling timer and leaves the checkpoint available to the next runner.

## Optional helpers

Package `rollout/jsonstore` adapts a raw byte slot (a table row, a file) to `rollout.Store`. `jsonstore.New` takes a `Config` whose `Load` returns a `jsonstore.Snapshot{Raw: raw, Revision: revision}` and a `Save` bound to that revision. `Save` returns the revision it committed. Revisions must increase across runs, even when clearing a slot. The package owns the one JSON encoding of `State` (`Marshal`, `Unmarshal`), rejects rows without a run ID with `ErrCorrupt` (which also matches `rollout.ErrInvalid`), and passes `Save` a `Change` holding the next state and its encoded bytes. `Change.Prev()` decodes the previous checkpoint on demand. `Save` still compares the revision and runs the optional `write` in the same transaction. `OnCommit` runs after a successful save, and `Latest` decodes the newest checkpoint seen without touching storage.

Package `rollout/gate` is a helper for samplers: `Threshold.Compare` compares categorized failure counts over unequal windows, with additive slack and a minimum sample count.

Package `rollout/schedule` keeps future starts in a shared revision-checked list when several operations compete for the same slot. A `Scheduler` works over a `Store` (or a `LoadFunc`). `Reserve` adds one entry per ID and `CheckReserve` reports whether it would succeed, `Fire` claims each due start and records its outcome, and `Cancel` removes an entry. If the receiver cannot acknowledge a dispatch, the claim and its `LastError` stay visible for reconciliation.

Read bytes and revision together. Keep the bytes stable through `Store.Load`.
Revisions may skip values, and the same revision must identify the same
bytes. Fail before committing if the revision would wrap. A zero revision
is valid for an empty slot. The adapter reports `jsonstore.ErrRevision`
if a revision conflicts with the cached bytes or a save fails to advance
the revision. A backend that returned success may already have committed
the business write. Check storage before retrying. Concurrent `OnCommit`
callbacks may complete out of order.
