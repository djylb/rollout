// Package gate compares categorized failure counts before and after a change,
// as an optional helper for a rollout health sampler.
package gate

import (
	"errors"
	"fmt"
	"maps"
	"math/big"
	"slices"
	"time"
)

// ErrInvalid reports a negative threshold, window or count.
var ErrInvalid = errors.New("gate: invalid argument")

// Tally holds event counts by category for one measurement window.
type Tally struct {
	Values map[string]int
	Window time.Duration
}

// Threshold compares normalized event rates. A category regresses when its
// observed count per baseline window exceeds Factor * baseline + Slack.
// MinSamples applies to the combined baseline and normalized observations.
type Threshold struct{ Factor, Slack, MinSamples int }

// Comparison reports regressions in category order. LowSamples is true when
// the counts alone cannot establish health and no regression was found.
type Comparison struct {
	Regressions []string
	LowSamples  bool
}

// Compare normalizes counts to whole events, rounding down. A zero window
// compares raw counts. All arithmetic is exact even for large counters.
func (g Threshold) Compare(before, after Tally) (Comparison, error) {
	var out Comparison
	if g.Factor < 0 || g.Slack < 0 || g.MinSamples < 0 || before.Window < 0 || after.Window < 0 {
		return out, fmt.Errorf("%w: negative threshold or window", ErrInvalid)
	}
	var total, n, limit big.Int
	for _, count := range before.Values {
		if count < 0 {
			return out, fmt.Errorf("%w: negative baseline count", ErrInvalid)
		}
		total.Add(&total, n.SetInt64(int64(count)))
	}
	for _, key := range slices.Sorted(maps.Keys(after.Values)) {
		count := after.Values[key]
		if count < 0 {
			return Comparison{}, fmt.Errorf("%w: negative observation count", ErrInvalid)
		}
		n.SetInt64(int64(count))
		if before.Window > 0 && after.Window > 0 && before.Window != after.Window {
			n.Mul(&n, limit.SetInt64(int64(before.Window)))
			n.Quo(&n, limit.SetInt64(int64(after.Window)))
		}
		total.Add(&total, &n)
		base := before.Values[key]
		limit.Mul(big.NewInt(int64(g.Factor)), big.NewInt(int64(base)))
		limit.Add(&limit, big.NewInt(int64(g.Slack)))
		if n.Cmp(&limit) > 0 {
			out.Regressions = append(out.Regressions, fmt.Sprintf("%s failures %s against %d before", key, n.String(), base))
		}
	}
	out.LowSamples = len(out.Regressions) == 0 && total.Cmp(big.NewInt(int64(g.MinSamples))) < 0
	return out, nil
}
