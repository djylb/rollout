package rollout_test

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/djylb/rollout"
)

func TestThreshold(t *testing.T) {
	g := rollout.Threshold{Factor: 2, Slack: 1, MinSamples: 5}
	b := rollout.Counts{Values: map[string]int{"a": 1}, Window: time.Minute}
	a := rollout.Counts{Values: map[string]int{"a": 6}, Window: 2 * time.Minute}
	c, err := g.Compare(b, a)
	if err != nil || !c.LowSamples || len(c.Regressions) != 0 {
		t.Fatal(c, err)
	}
	a.Values = map[string]int{"z": 4, "a": 8}
	c, err = g.Compare(b, a)
	if err != nil || c.LowSamples || !slices.Equal(c.Regressions, []string{"a failures 4 against 1 before", "z failures 2 against 0 before"}) {
		t.Fatal(c, err)
	}
	b.Values["a"] = math.MaxInt
	a.Values = map[string]int{"a": math.MaxInt}
	c, err = g.Compare(b, a)
	if err != nil || c.LowSamples || len(c.Regressions) != 0 {
		t.Fatal(c, err)
	}
	a.Values["a"] = -1
	if _, err = g.Compare(b, a); !errors.Is(err, rollout.ErrInvalid) {
		t.Fatal(err)
	}
}

func ExampleThreshold_Compare() {
	g := rollout.Threshold{Factor: 2, Slack: 1}
	before := rollout.Counts{Values: map[string]int{"timeout": 2}, Window: time.Minute}
	after := rollout.Counts{Values: map[string]int{"timeout": 12}, Window: 2 * time.Minute}
	report, err := g.Compare(before, after)
	fmt.Println(report.Regressions, err)
	// Output: [timeout failures 6 against 2 before] <nil>
}
