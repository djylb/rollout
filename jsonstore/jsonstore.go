// Package jsonstore adapts a raw byte slot to rollout.Store. It owns the one
// encoding of a rollout.State checkpoint (JSON), the rejection of unreadable
// rows, and the capture of the revision a commit must compare against.
package jsonstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync/atomic"

	"github.com/djylb/rollout"
)

// ErrCorrupt reports a stored checkpoint that cannot be decoded or does not
// identify a run. It also matches rollout.ErrInvalid.
var ErrCorrupt = fmt.Errorf("%w: corrupt checkpoint", rollout.ErrInvalid)

// ErrRevision reports a conflicting, exhausted or non-increasing revision.
// A Save that reports success with an invalid revision may have committed.
var ErrRevision = fmt.Errorf("%w: inconsistent checkpoint revision", rollout.ErrInvalid)

var errNoRun = errors.New("missing run id")

// Marshal returns the stored form of a checkpoint. It is the only encoding
// of State the Store reads and writes; hosts that keep the bytes elsewhere
// should use it too.
func Marshal[T, D any](s rollout.State[T, D]) ([]byte, error) {
	b, err := json.Marshal(&s) //nolint:musttag // The exported field names of State are the stored format.
	if err != nil {
		return nil, fmt.Errorf("rollout: encode checkpoint: %w", err)
	}
	return b, nil
}

// Unmarshal decodes a stored checkpoint. Empty input is the empty slot and
// yields the zero State. Anything that decodes without a RunID is rejected
// with ErrCorrupt.
func Unmarshal[T, D any](raw []byte) (rollout.State[T, D], error) {
	var s rollout.State[T, D]
	if len(raw) == 0 {
		return s, nil
	}
	err := json.Unmarshal(raw, &s) //nolint:musttag // The exported field names of State are the stored format.
	if err == nil && s.RunID == "" {
		err = errNoRun
	}
	if err != nil {
		return rollout.State[T, D]{}, fmt.Errorf("%w: %w", ErrCorrupt, err)
	}
	return s, nil
}

// Change describes one checkpoint replacement. Raw is Marshal(Next).
// Treat Next and Raw as read-only.
type Change[T, D any] struct {
	Next rollout.State[T, D]
	Raw  []byte
	prev []byte
}

// Prev decodes a private copy of the checkpoint the commit was bound to.
func (c Change[T, D]) Prev() (rollout.State[T, D], error) {
	return Unmarshal[T, D](c.prev)
}

// Snapshot pairs the bytes and revision read atomically from one slot.
// Raw must remain stable until Store.Load returns. Equal revisions identify
// identical bytes. An empty slot may have revision zero.
type Snapshot struct {
	Raw      []byte
	Revision uint64
}

// Save persists a change. It must compare the revision of the Load that
// returned it, run write (if non-nil) in the same transaction and replace the
// stored bytes, as rollout.Commit requires. An empty slot needs a create-only
// save. On success return the new revision committed by this transaction.
// It must exceed the loaded revision and may skip values. Never wrap it.
type Save[T, D any] func(ctx context.Context, c Change[T, D], write func(context.Context) error) (revision uint64, err error)

// Load reads the stored bytes of one slot (nil or empty for an empty slot)
// together with its revision and the Save bound to it. Revisions must increase
// across all writes to the slot, including clearing it and starting a new run.
type Load[T, D any] func(ctx context.Context) (snapshot Snapshot, save Save[T, D], err error)

// Config configures a Store.
type Config[T, D any] struct {
	// Load reads the slot. Required.
	Load Load[T, D]
	// OnCommit runs after Save has succeeded, with the context of the
	// commit. It must not block.
	OnCommit func(ctx context.Context, c Change[T, D])
}

// Store implements rollout.Store over Config.Load. It is safe for concurrent
// use and keeps the encoded bytes of the newest checkpoint it has seen for
// Latest.
type Store[T, D any] struct {
	cfg   Config[T, D]
	cache atomic.Pointer[Snapshot]
}

var _ rollout.Store[int, int] = (*Store[int, int])(nil)

// New returns a Store. A nil Config.Load is rollout.ErrInvalid.
func New[T, D any](cfg Config[T, D]) (*Store[T, D], error) {
	if cfg.Load == nil {
		return nil, fmt.Errorf("%w: jsonstore load required", rollout.ErrInvalid)
	}
	return &Store[T, D]{cfg: cfg}, nil
}

// A read or save may return after a newer revision has already been seen.
// The caller supplies privately owned bytes.
func (s *Store[T, D]) publish(next *Snapshot) error {
	for {
		old := s.cache.Load()
		if old != nil && old.Revision >= next.Revision {
			if old.Revision == next.Revision && !bytes.Equal(old.Raw, next.Raw) {
				return ErrRevision
			}
			return nil
		}
		if s.cache.CompareAndSwap(old, next) {
			return nil
		}
	}
}

// Load implements rollout.Store.
func (s *Store[T, D]) Load(ctx context.Context) (rollout.State[T, D], rollout.Commit[T, D], error) {
	snap, save, err := s.cfg.Load(ctx)
	if err != nil {
		return rollout.State[T, D]{}, nil, err
	}
	state, err := Unmarshal[T, D](snap.Raw)
	if err != nil {
		return state, nil, err
	}
	if save == nil {
		return state, nil, fmt.Errorf("%w: jsonstore save missing", rollout.ErrInvalid)
	}
	if prev := s.cache.Load(); prev != nil && prev.Revision == snap.Revision {
		if !bytes.Equal(prev.Raw, snap.Raw) {
			return state, nil, ErrRevision
		}
		return state, s.commit(*prev, save), nil
	}
	snap.Raw = bytes.Clone(snap.Raw)
	if err = s.publish(&snap); err != nil {
		return state, nil, err
	}
	return state, s.commit(snap, save), nil
}

func (s *Store[T, D]) commit(prev Snapshot, save Save[T, D]) rollout.Commit[T, D] {
	return func(ctx context.Context, next rollout.State[T, D], write func(context.Context) error) error {
		if prev.Revision == math.MaxUint64 {
			return ErrRevision
		}
		b, err := Marshal(next)
		if err != nil {
			return err
		}
		c := Change[T, D]{prev: prev.Raw, Next: next, Raw: b}
		cached := bytes.Clone(b)
		newRevision, err := save(ctx, c, write)
		if err != nil {
			return err
		}
		if newRevision <= prev.Revision {
			return ErrRevision
		}
		if err = s.publish(&Snapshot{Raw: cached, Revision: newRevision}); err != nil {
			return err
		}
		if s.cfg.OnCommit != nil {
			s.cfg.OnCommit(ctx, c)
		}
		return nil
	}
}

// Latest decodes a private copy of the newest checkpoint this Store has
// loaded or committed, without touching storage. Before the first Load it
// returns the zero State.
func (s *Store[T, D]) Latest() (rollout.State[T, D], error) {
	latest := s.cache.Load()
	if latest == nil {
		return rollout.State[T, D]{}, nil
	}
	return Unmarshal[T, D](latest.Raw)
}
