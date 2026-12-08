package adminapi

import (
	"testing"
	"time"
)

func TestGangLoadBudgetGrowsWithTheWeights(t *testing.T) {
	for _, c := range []struct {
		bytes int64
		want  time.Duration
	}{
		{-1, 15 * time.Minute},
		{0, 15 * time.Minute},                // not recorded
		{3_000_000_000, 16 * time.Minute},    // a 3 GB model
		{84_000_000_000, 43 * time.Minute},   // GLM-4.6 at 1 bit: needed 19 m 23 s
		{600_000_000_000, 215 * time.Minute}, // a 600 GB model
	} {
		if got := GangLoadBudget(c.bytes); got != c.want {
			t.Errorf("GangLoadBudget(%d) = %s, want %s", c.bytes, got, c.want)
		}
	}
}
