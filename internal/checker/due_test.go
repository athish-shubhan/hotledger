package checker

import (
	"testing"

	"hotledger/internal/history"
	"hotledger/internal/model"
)

// Three bids refused after the deadline (at 1 s): one that was due and sent in
// time, one that waited in the load generator, and one that was due too late. The
// second was submitted twice, and the later copy finished first.
func TestClosedBidsDueAndSentInTime(t *testing.T) {
	const ms = 1_000_000
	bid := func(id, due, sent, done int64) history.Op {
		return history.Op{ID: id, Kind: "bid", Auction: 1, Bidder: id, Amount: 100, Due: due * ms, Invoke: sent * ms, Complete: done * ms, Result: "rejected"}
	}
	ops := []history.Op{bid(1, 900, 990, 1010), bid(2, 1100, 1200, 1210), bid(2, 950, 1190, 1220), bid(3, 1100, 1100, 1110)}
	snap := model.AuctionSnapshot{Auctions: map[int64]model.AuctionState{1: {ID: 1, DeadlineUs: 1_000_000, HardEndUs: 1_000_000}}}
	for id, at := range map[int64]int64{1: 1005, 2: 1205, 3: 1105} {
		snap.Bids = append(snap.Bids, model.RecordedBid{ID: id, Auction: 1, Bidder: id, Amount: 100, Reason: model.ReasonClosed, TsUs: at * 1000})
	}
	r := CheckAuction(model.AuctionRules{}, snap.Auctions, ops, snap, LinOptions{})
	if r.ClosedRejections != 3 || r.ClosedDueInTime != 2 || r.ClosedSentInTime != 1 {
		t.Fatalf("closed %d, due in time %d, sent in time %d; want 3, 2, 1", r.ClosedRejections, r.ClosedDueInTime, r.ClosedSentInTime)
	}
}
