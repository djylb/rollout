// Package jsonstore adapts a raw byte slot to rollout.Store. It owns the one
// encoding of a rollout.State checkpoint (JSON), the rejection of unreadable
// rows, and the capture of the revision a commit must compare against.
package jsonstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/djylb/rollout"
)

// ErrCorrupt reports a stored checkpoint that cannot be decoded or does not
// identify a run. It also matches rollout.ErrInvalid.
var ErrCorrupt = fmt.Errorf("%w: corrupt checkpoint", rollout.ErrInvalid)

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

// Change describes one checkpoint replacement. Prev is the state the commit
// was bound to and Next the state replacing it; Raw is Marshal(Next).
type Change[T, D any] struct {
	Prev, Next rollout.State[T, D]
	Raw        []byte
}

// Save persists a change. It must compare the revision of the Load that
// returned it, run write (if non-nil) in the same transaction and replace the
// stored bytes, as rollout.Commit requires. An empty slot needs a create-only
// save.
type Save[T, D any] func(ctx context.Context, c Change[T, D], write func(context.Context) error) error

// Load reads the stored bytes of one slot (nil or empty for an empty slot)
// together with the Save bound to the revision it read.
type Load[T, D any] func(ctx context.Context) (raw []byte, save Save[T, D], err error)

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
	cache atomic.Pointer[[]byte]
}

var _ rollout.Store[int, int] = (*Store[int, int])(nil)

// New returns a Store. A nil Config.Load is rollout.ErrInvalid.
func New[T, D any](cfg Config[T, D]) (*Store[T, D], error) {
	if cfg.Load == nil {
		return nil, fmt.Errorf("%w: jsonstore load required", rollout.ErrInvalid)
	}
	return &Store[T, D]{cfg: cfg}, nil
}

// Load implements rollout.Store.
func (s *Store[T, D]) Load(ctx context.Context) (rollout.State[T, D], rollout.Commit[T, D], error) {
	cached := s.cache.Load()
	raw, save, err := s.cfg.Load(ctx)
	if err != nil {
		return rollout.State[T, D]{}, nil, err
	}
	state, err := Unmarshal[T, D](raw)
	if err != nil {
		return state, nil, err
	}
	if save == nil {
		return state, nil, fmt.Errorf("%w: jsonstore save missing", rollout.ErrInvalid)
	}
	// A slow reader must not replace the result of a concurrent commit.
	s.cache.CompareAndSwap(cached, &raw)
	return state, func(ctx context.Context, next rollout.State[T, D], write func(context.Context) error) error {
		b, err := Marshal(next)
		if err != nil {
			return err
		}
		c := Change[T, D]{Prev: state, Next: next, Raw: b}
		if err = save(ctx, c, write); err != nil {
			return err
		}
		s.cache.Store(&b)
		if s.cfg.OnCommit != nil {
			s.cfg.OnCommit(ctx, c)
		}
		return nil
	}, nil
}

// Latest decodes a private copy of the newest checkpoint this Store has
// loaded or committed, without touching storage. Before the first Load it
// returns the zero State.
func (s *Store[T, D]) Latest() (rollout.State[T, D], error) {
	raw := s.cache.Load()
	if raw == nil {
		return rollout.State[T, D]{}, nil
	}
	return Unmarshal[T, D](*raw)
}
