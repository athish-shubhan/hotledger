package run

import (
	"testing"
	"time"

	"hotledger/internal/history"
)

func ops(ms ...int64) []history.Op {
	var out []history.Op
	for _, t := range ms {
		out = append(out, history.Op{Invoke: t * 1e6, Complete: t * 1e6, Result: "applied"})
	}
	return out
}

func TestASystemThatNeverComesBackIsNotAZeroOutage(t *testing.T) {
	crash := []FaultEvent{{Kind: "crash", What: "db", AtNs: 10_000 * 1e6}, {Kind: "restart", What: "db", AtNs: 12_000 * 1e6}}
	r := recovery(ops(9_000, 9_500, 9_999), nil, crash, 0, 25_000*1e6)[0]
	if !r.NeverResumed || r.OutageMs != 15_000 || r.Recover90Ms != -1 {
		t.Errorf("got %+v", r)
	}
	r = recovery(ops(9_000, 9_999, 13_000, 13_100), nil, crash, 0, 25_000*1e6)[0]
	if r.NeverResumed || r.ResumeMs != 1_000 {
		t.Errorf("got %+v", r)
	}
}

func TestLongestGapStopsAtTheWindow(t *testing.T) {
	if got := longestGap([]int64{5e9}, 0, 100e9, 30*time.Second); got != 25_000 {
		t.Errorf("got %v ms", got)
	}
}
