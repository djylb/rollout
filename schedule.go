package rollout

import (
	"context"
	"crypto/rand"
	"fmt"
	"slices"
	"time"
)

// Reservation is a scheduled start. ID is unique while reserved. Claim is
// assigned before dispatch. Error records a failed or unconfirmed start.
type Reservation[P any] struct {
	ID      string
	At      time.Time
	Payload P
	Claim   string
	Error   string
}

// Schedule loads a detached list and its revision-bound replacement function.
// A rejected replacement must leave the entire schedule unchanged.
type Schedule[P any] func(ctx context.Context) ([]Reservation[P], func(context.Context, []Reservation[P]) error, error)

func (q Schedule[P]) load(ctx context.Context) ([]Reservation[P], func(context.Context, []Reservation[P]) error, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if q == nil {
		return nil, nil, fmt.Errorf("%w: schedule loader required", ErrInvalid)
	}
	list, save, err := q(ctx)
	if err == nil && save == nil {
		return nil, nil, fmt.Errorf("%w: schedule commit required", ErrInvalid)
	}
	return list, save, err
}

// Reserve checks availability and, unless preview, reserves the slot.
func (q Schedule[P]) Reserve(ctx context.Context, id string, at time.Time, payload P, preview bool) error {
	if q == nil || id == "" {
		return fmt.Errorf("%w: schedule and id required", ErrInvalid)
	}
	list, save, err := q.load(ctx)
	if err != nil {
		return err
	}
	if slices.ContainsFunc(list, func(e Reservation[P]) bool { return e.ID == id }) {
		return ErrActive
	}
	if preview {
		return nil
	}
	return save(ctx, append(list, Reservation[P]{ID: id, At: at, Payload: payload}))
}

// Cancel removes a reservation or acknowledges an uncertain dispatch.
// It reports whether the ID was present. An accepted start may already run.
func (q Schedule[P]) Cancel(ctx context.Context, id string) (bool, error) {
	list, save, err := q.load(ctx)
	if err != nil {
		return false, err
	}
	i := slices.IndexFunc(list, func(e Reservation[P]) bool { return e.ID == id })
	if i < 0 {
		return false, nil
	}
	return true, save(ctx, slices.Delete(list, i, i+1))
}

// Fire claims each due reservation before calling start, then removes it on
// success or records the returned error. A crash or failed acknowledgement
// leaves a visible unconfirmed claim. Subsequent polls never repeat a
// non-idempotent start. Inspect the receiver and Cancel to clear the claim.
func (q Schedule[P]) Fire(ctx context.Context, now time.Time, start func(context.Context, Reservation[P]) error) error {
	if q == nil || start == nil {
		return fmt.Errorf("%w: schedule and start required", ErrInvalid)
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		list, save, err := q.load(ctx)
		if err != nil {
			return err
		}
		i := slices.IndexFunc(list, func(e Reservation[P]) bool { return e.Claim == "" && e.Error == "" && !e.At.After(now) })
		if i < 0 {
			return nil
		}
		e := list[i]
		e.Claim = rand.Text()
		e.Error = "start outcome unconfirmed"
		list[i] = e
		if err = save(ctx, list); err != nil {
			return err
		}
		startErr := start(ctx, e)
		list, save, err = q.load(ctx)
		if err != nil {
			return err
		}
		i = slices.IndexFunc(list, func(entry Reservation[P]) bool { return entry.Claim == e.Claim })
		if i < 0 {
			continue
		}
		if startErr == nil {
			list = slices.Delete(list, i, i+1)
		} else {
			list[i].Error = startErr.Error()
		}
		if err = save(ctx, list); err != nil {
			return err
		}
	}
}
