package checker

import (
	"testing"
	"time"

	"hotledger/internal/history"
	"hotledger/internal/model"
)

const (
	dl = int64(100_000_000) // deadline, us
	ms = int64(1_000)
)

// record is one auction's history as a design would leave it: the bids, their client ops and the final row.
type record struct {
	ops  []history.Op
	snap model.AuctionSnapshot
}

// add records one decided bid; from and to bound the client's request (us).
func (r *record) add(id, amount, ts, high, from, to int64, reason string) {
	res := "applied"
	if reason != "" {
		res = "rejected"
	}
	r.ops = append(r.ops, history.Op{ID: id, Kind: "bid", Auction: 1, Bidder: id, Amount: amount, Result: res,
		Reason: reason, TsUs: ts, High: high, Invoke: from * 1000, Complete: to * 1000})
	r.snap.Bids = append(r.snap.Bids, model.RecordedBid{ID: id, Auction: 1, Bidder: id, Amount: amount,
		Accepted: reason == "", Reason: reason, TsUs: ts, High: high})
}

func (r *record) check(rules model.AuctionRules) AuctionReport {
	init := map[int64]model.AuctionState{1: {ID: 1, DeadlineUs: dl, HardEndUs: dl + 60_000_000}}
	return CheckAuction(rules, init, r.ops, r.snap, LinOptions{Timeout: time.Second, PorcupineMaxWidth: 10, PorcupineMaxOps: 100})
}

// A bid is refused as closed, then an earlier-stamped one is accepted: the auction changes its winner after
// it was seen closed. Every other rule holds, because the two requests overlap.
func TestClosedStaysClosed(t *testing.T) {
	for name, extended := range map[string]bool{"extended": true, "fixed": false} {
		rules := model.DefaultAuctionRules()
		rules.Extended = extended
		end := dl
		if extended {
			end = dl - ms + rules.WindowUs
		}
		var r record
		r.add(1, 100, dl-10_000*ms, 100, dl-10_001*ms, dl-9_999*ms, "")
		r.add(2, 500, dl+ms, 100, dl-2*ms, dl+10*ms, model.ReasonClosed)
		r.add(3, 101, dl-ms, 101, dl-2*ms, dl+10*ms, "")
		r.snap.Auctions = map[int64]model.AuctionState{1: {ID: 1, High: 101, Bidder: 3, DeadlineUs: end}}
		rep := r.check(rules)
		if len(rep.Violations) != 1 || rep.Violations[0].Invariant != "A9 closed stays closed" {
			t.Errorf("%s: want only A9, got\n%s", name, rep)
		}
	}
}

func TestEveryAuctionRuleFires(t *testing.T) {
	clean := func() *record {
		r := &record{}
		r.add(1, 100, 10*ms, 100, 9*ms, 11*ms, "")
		r.add(2, 50, 20*ms, 100, 19*ms, 21*ms, model.ReasonLow)
		r.snap.Auctions = map[int64]model.AuctionState{1: {ID: 1, High: 100, Bidder: 1, DeadlineUs: dl}}
		return r
	}
	if rep := clean().check(model.DefaultAuctionRules()); !rep.OK {
		t.Fatalf("clean history:\n%s", rep)
	}
	for want, breakIt := range map[string]func(r *record){
		"A1 highest wins": func(r *record) { r.snap.Auctions[1] = model.AuctionState{ID: 1, High: 90, Bidder: 1, DeadlineUs: dl} },
		"A2 deadline rule": func(r *record) {
			r.snap.Auctions[1] = model.AuctionState{ID: 1, High: 100, Bidder: 1, DeadlineUs: dl + 1}
		},
		"A3 no lost bids":       func(r *record) { r.ops[1].Result = "applied" },
		"A4 at-most-once":       func(r *record) { r.snap.Bids = append(r.snap.Bids, r.snap.Bids[1]) },
		"A5 received in time":   func(r *record) { r.ops[1].Invoke, r.ops[1].Complete = 30*ms*1000, 31*ms*1000 },
		"A6 no phantoms":        func(r *record) { r.snap.Bids[1].Amount = 51 },
		"A7 consistent replies": func(r *record) { r.ops = append(r.ops, r.ops[1]); r.ops[2].Result = "applied" },
	} {
		r := clean()
		breakIt(r)
		if rep := r.check(model.DefaultAuctionRules()); !hasViolation(rep.Violations, want) {
			t.Errorf("%s not caught:\n%s", want, rep)
		}
	}
}

func hasViolation(vs []Violation, inv string) bool {
	for _, v := range vs {
		if v.Invariant == inv {
			return true
		}
	}
	return false
}
