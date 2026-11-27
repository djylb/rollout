// Package schedule keeps future starts in a shared, revision-checked list and
// fires each due start at most once. It is independent of the rollout engine;
// a start callback typically calls Engine.Start.
package schedule

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"time"
)

// Errors that a caller can distinguish with errors.Is.
var (
	ErrInvalid = errors.New("schedule: invalid argument")
	ErrExists  = errors.New("schedule: id already reserved")
)

// unconfirmed is the LastError of a claimed entry until its start returns.
const unconfirmed = "start outcome unconfirmed"

// Entry is a scheduled start. ID is unique while reserved. Claim is assigned
// before dispatch. LastError records a failed or unconfirmed start; such an
// entry is not fired again until Cancel removes it.
type Entry[P any] struct {
	ID        string
	At        time.Time
	Payload   P
	Claim     string
	LastError string
}

// ReplaceFunc replaces the whole list read by the Load that returned it. It
// must refuse when the list has changed since, leaving it unchanged.
type ReplaceFunc[P any] func(ctx context.Context, next []Entry[P]) error

// Store loads a detached copy of the list and its revision-bound
// replacement.
type Store[P any] interface {
	Load(ctx context.Context) ([]Entry[P], ReplaceFunc[P], error)
}

// LoadFunc adapts a function to a Store.
type LoadFunc[P any] func(ctx context.Context) ([]Entry[P], ReplaceFunc[P], error)

// Load calls f.
func (f LoadFunc[P]) Load(ctx context.Context) ([]Entry[P], ReplaceFunc[P], error) { return f(ctx) }

// Scheduler operates on the list held by Store. Its methods are safe for
// concurrent use when the store's replacement is revision checked.
type Scheduler[P any] struct {
	Store Store[P]
}

func (s Scheduler[P]) load(ctx context.Context) ([]Entry[P], ReplaceFunc[P], error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if s.Store == nil {
		return nil, nil, fmt.Errorf("%w: store required", ErrInvalid)
	}
	list, replace, err := s.Store.Load(ctx)
	if err == nil && replace == nil {
		return nil, nil, fmt.Errorf("%w: replace function required", ErrInvalid)
	}
	return list, replace, err
}

// CheckReserve reports whether Reserve of id would succeed now, without
// changing the list: ErrExists when id is already reserved.
func (s Scheduler[P]) CheckReserve(ctx context.Context, id string) error {
	_, _, err := s.find(ctx, id)
	return err
}

func (s Scheduler[P]) find(ctx context.Context, id string) ([]Entry[P], ReplaceFunc[P], error) {
	if id == "" {
		return nil, nil, fmt.Errorf("%w: id required", ErrInvalid)
	}
	list, replace, err := s.load(ctx)
	if err != nil {
		return nil, nil, err
	}
	if slices.ContainsFunc(list, func(e Entry[P]) bool { return e.ID == id }) {
		return nil, nil, ErrExists
	}
	return list, replace, nil
}

// Reserve adds a start of payload at the given time under id. It returns
// ErrExists when id is already reserved.
func (s Scheduler[P]) Reserve(ctx context.Context, id string, at time.Time, payload P) error {
	list, replace, err := s.find(ctx, id)
	if err != nil {
		return err
	}
	return replace(ctx, append(list, Entry[P]{ID: id, At: at, Payload: payload}))
}

// Cancel removes an entry, including one with an unconfirmed claim, and
// reports whether it was present. A start already accepted may still run.
func (s Scheduler[P]) Cancel(ctx context.Context, id string) (bool, error) {
	list, replace, err := s.load(ctx)
	if err != nil {
		return false, err
	}
	i := slices.IndexFunc(list, func(e Entry[P]) bool { return e.ID == id })
	if i < 0 {
		return false, nil
	}
	return true, replace(ctx, slices.Delete(list, i, i+1))
}

// Fire claims each entry due at now before calling start, then removes it on
// success or records the returned error in LastError. A crash or failed
// acknowledgement leaves a visible unconfirmed claim, so later calls never
// repeat a non-idempotent start. Inspect the receiver and Cancel to clear it.
func (s Scheduler[P]) Fire(ctx context.Context, now time.Time, start func(context.Context, Entry[P]) error) error {
	if start == nil {
		return fmt.Errorf("%w: start required", ErrInvalid)
	}
	for {
		list, replace, err := s.load(ctx)
		if err != nil {
			return err
		}
		i := slices.IndexFunc(list, func(e Entry[P]) bool { return e.Claim == "" && e.LastError == "" && !e.At.After(now) })
		if i < 0 {
			return nil
		}
		e := list[i]
		e.Claim = rand.Text()
		e.LastError = unconfirmed
		list[i] = e
		if err = replace(ctx, list); err != nil {
			return err
		}
		startErr := start(ctx, e)
		list, replace, err = s.load(ctx)
		if err != nil {
			return err
		}
		i = slices.IndexFunc(list, func(entry Entry[P]) bool { return entry.Claim == e.Claim })
		if i < 0 {
			continue
		}
		if startErr == nil {
			list = slices.Delete(list, i, i+1)
		} else {
			list[i].LastError = startErr.Error()
		}
		if err = replace(ctx, list); err != nil {
			return err
		}
	}
}
