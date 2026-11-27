package rollout_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/djylb/rollout"
)

func TestScheduleReceipts(t *testing.T) {
	type entry = rollout.Reservation[int]
	var list []entry
	saves, fail := 0, 0
	q := rollout.Schedule[int](func(context.Context) ([]entry, func(context.Context, []entry) error, error) {
		rev := saves
		return slices.Clone(list), func(_ context.Context, next []entry) error {
			saves++
			if saves == fail || rev+1 != saves {
				return errRefused
			}
			list = next
			return nil
		}, nil
	})
	ctx := t.Context()
	at := time.Unix(100, 0)
	if err := q.Reserve(ctx, "x", at, 1, true); err != nil || len(list) != 0 {
		t.Fatal(err)
	}
	if err := q.Reserve(ctx, "x", at, 1, false); err != nil {
		t.Fatal(err)
	}
	if err := q.Reserve(ctx, "x", at, 2, false); !errors.Is(err, rollout.ErrActive) {
		t.Fatal(err)
	}
	calls := 0
	start := func(context.Context, entry) error { calls++; return nil }
	if err := q.Fire(ctx, at.Add(-1), start); err != nil || calls != 0 {
		t.Fatal(err)
	}
	fail = saves + 1
	if err := q.Fire(ctx, at, start); !errors.Is(err, errRefused) || calls != 0 {
		t.Fatal(err)
	}
	fail = saves + 2
	if err := q.Fire(ctx, at, start); !errors.Is(err, errRefused) || calls != 1 {
		t.Fatal(err)
	}
	if list[0].Claim == "" || list[0].Error == "" {
		t.Fatal(list)
	}
	if err := q.Fire(ctx, at, start); err != nil || calls != 1 {
		t.Fatal("unconfirmed start repeated", err)
	}
	if ok, err := q.Cancel(ctx, "x"); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if ok, err := q.Cancel(ctx, "x"); err != nil || ok {
		t.Fatal(ok, err)
	}
	checkScheduledFailure(ctx, t, q, at, &list)
}

func checkScheduledFailure(ctx context.Context, t *testing.T, q rollout.Schedule[int], at time.Time, list *[]rollout.Reservation[int]) {
	t.Helper()
	for _, id := range []string{"a", "b"} {
		if err := q.Reserve(ctx, id, at, 1, false); err != nil {
			t.Fatal(err)
		}
	}
	if err := q.Fire(ctx, at, func(_ context.Context, e rollout.Reservation[int]) error {
		if e.ID == "a" {
			return errRefused
		}
		return nil
	}); err != nil || len(*list) != 1 || (*list)[0].Error != errRefused.Error() {
		t.Fatal(list, err)
	}
}

func ExampleSchedule_Fire() {
	type entry = rollout.Reservation[string]
	// This example has one writer. A database compares the revision in its
	// transaction when saving concurrent reservations.
	var list []entry
	var revision int
	q := rollout.Schedule[string](func(context.Context) ([]entry, func(context.Context, []entry) error, error) {
		read := revision
		return slices.Clone(list), func(_ context.Context, next []entry) error {
			if read != revision {
				return errRefused
			}
			list = next
			revision++
			return nil
		}, nil
	})
	ctx := context.Background()
	at := time.Unix(100, 0)
	if err := q.Reserve(ctx, "nightly", at, "release-2", false); err != nil {
		panic(err)
	}
	err := q.Fire(ctx, at, func(_ context.Context, e entry) error {
		fmt.Println(e.ID, e.Payload)
		return nil
	})
	if err != nil {
		panic(err)
	}
	fmt.Println(len(list))
	// Output:
	// nightly release-2
	// 0
}
