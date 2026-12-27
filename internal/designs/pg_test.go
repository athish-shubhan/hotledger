package designs_test

// The SQL designs against a real Postgres (HOTLEDGER_TEST_DSN, wiped), in a schema of their own so that they
// can run beside the writer's tests.

import (
	"context"
	"database/sql"
	"math/rand/v2"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hotledger/internal/checker"
	"hotledger/internal/designs"
	"hotledger/internal/history"
	"hotledger/internal/model"
	"hotledger/internal/store"
)

var layout = model.Layout{Viewers: 40, Creators: 3, Sem: model.SemWallet}

const slots = 4

func openPG(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("HOTLEDGER_TEST_DSN")
	if dsn == "" {
		if os.Getenv("CI") != "" {
			t.Fatal("HOTLEDGER_TEST_DSN is not set in CI")
		}
		t.Skip("set HOTLEDGER_TEST_DSN to a Postgres database that may be wiped")
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", "designs_test")
	u.RawQuery = q.Encode()
	db, err := store.Open(u.String(), 40)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.ExecContext(t.Context(), `CREATE SCHEMA IF NOT EXISTS designs_test`); err != nil {
		t.Fatal(err)
	}
	return db
}

// load sends 2,000 gifts and withdrawals from 32 goroutines, one in ten of them twice at once, while another
// goroutine reads the bank's total from db (nil: no reads). It returns the history and the number of wrong reads.
func load(t *testing.T, db *sql.DB, d designs.Ledger) (ops []history.Op, wrongReads int) {
	ctx, stop := context.WithCancel(t.Context())
	var reader, workers sync.WaitGroup
	reader.Go(func() {
		for db != nil && ctx.Err() == nil {
			var total, lowest int64
			if err := db.QueryRowContext(t.Context(), `SELECT sum(balance), min(balance) FROM accounts`).Scan(&total, &lowest); err != nil {
				t.Error(err)
				return
			}
			if total != layout.TotalInitial() || lowest < 0 {
				wrongReads++
			}
		}
	})
	var mu sync.Mutex
	next := make(chan model.Transfer)
	send := func(tr model.Transfer, dup bool) {
		op := history.FromTransfer(tr)
		op.Dup, op.Invoke = dup, time.Now().UnixNano()
		var o model.Outcome
		var err error
		for range 5 { // a deadlock or a lost race for the key is retried with the same id
			if o, err = d.Transfer(t.Context(), tr); err == nil {
				break
			}
		}
		op.Complete, op.Result = time.Now().UnixNano(), o.String()
		mu.Lock()
		ops = append(ops, op)
		mu.Unlock()
	}
	for range 32 {
		workers.Go(func() {
			for tr := range next {
				if tr.ID%10 != 0 {
					send(tr, false)
					continue
				}
				var twice sync.WaitGroup
				twice.Go(func() { send(tr, false) })
				twice.Go(func() { send(tr, true) })
				twice.Wait()
			}
		})
	}
	rng := rand.New(rand.NewPCG(1, 1))
	for id := int64(1); id <= 2000; id++ {
		tr := model.Transfer{ID: id, Kind: model.Gift, Src: layout.Viewer(rng.Int64N(layout.Viewers)), Dst: layout.Creator(rng.Int64N(2)), Amount: 1 + rng.Int64N(20)}
		if rng.IntN(10) == 0 {
			tr.Kind, tr.Src, tr.Dst = model.Withdraw, tr.Dst, layout.Payout()
		}
		next <- tr
	}
	close(next)
	workers.Wait()
	stop()
	reader.Wait()
	return ops, wrongReads
}

func TestWalletDesigns(t *testing.T) {
	for _, c := range []struct {
		name   string
		slots  int
		new    func(db *sql.DB) designs.Ledger
		broken bool // a seeded bug the checker must catch
	}{
		{"rowlock", 1, func(db *sql.DB) designs.Ledger { return designs.NewRowLock(db, "") }, false},
		{"condupdate", 1, func(db *sql.DB) designs.Ledger { return designs.NewCondUpdate(db, "") }, false},
		{"escrow", slots, func(db *sql.DB) designs.Ledger { return designs.NewEscrow(db, layout, slots, false) }, false},
		{"escrow+hint", slots, func(db *sql.DB) designs.Ledger { return designs.NewEscrow(db, layout, slots, true) }, false},
		{"nolock", 1, func(db *sql.DB) designs.Ledger { return designs.NewRowLock(db, "nolock") }, true},
		{"onconflict", 1, func(db *sql.DB) designs.Ledger { return designs.NewCondUpdate(db, "onconflict") }, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			db := openPG(t)
			if err := store.Init(t.Context(), db, layout, c.slots, 1); err != nil {
				t.Fatal(err)
			}
			ops, wrongReads := load(t, db, c.new(db))
			st, err := store.Snapshot(t.Context(), db)
			if err != nil {
				t.Fatal(err)
			}
			r := checker.Check(layout, ops, st)
			if !c.broken && (!r.OK || wrongReads != 0) {
				t.Fatalf("%d wrong total reads\n%s", wrongReads, r)
			}
			if c.broken && r.OK {
				t.Fatalf("the seeded bug was not caught\n%s", r)
			}
		})
	}
}

var auctionDesigns = map[string]func(db *sql.DB, rules model.AuctionRules) designs.Auctioneer{
	"rowlock":    func(db *sql.DB, r model.AuctionRules) designs.Auctioneer { return designs.NewAuctionRowLock(db, r, "") },
	"condupdate": func(db *sql.DB, r model.AuctionRules) designs.Auctioneer { return designs.NewAuctionCond(db, r, "") },
}

func seedAuctions(t *testing.T, db *sql.DB, deadlines []time.Time, hard time.Duration) map[int64]model.AuctionState {
	t.Helper()
	if err := store.Init(t.Context(), db, layout, 1, 1); err != nil {
		t.Fatal(err)
	}
	init := map[int64]model.AuctionState{}
	var states []model.AuctionState
	for i, d := range deadlines {
		s := model.AuctionState{ID: int64(i + 1), DeadlineUs: d.UnixMicro(), HardEndUs: d.Add(hard).UnixMicro()}
		init[s.ID], states = s, append(states, s)
	}
	if err := store.SeedAuctions(t.Context(), db, states); err != nil {
		t.Fatal(err)
	}
	return init
}

// place sends one bid and returns the client's view of it.
func place(t *testing.T, d designs.Auctioneer, b model.Bid) history.Op {
	op := history.Op{ID: b.ID, Kind: "bid", Auction: b.Auction, Bidder: b.Bidder, Amount: b.Amount, Result: "unknown", Invoke: time.Now().UnixNano()}
	r, err := d.Bid(t.Context(), b)
	op.Complete = time.Now().UnixNano()
	if err != nil {
		t.Error(err)
		return op
	}
	op.Result, op.Reason, op.TsUs, op.High = model.Rejected.String(), r.Reason, r.TsUs, r.High
	if r.Accepted {
		op.Result = model.Applied.String()
	}
	return op
}

func checkAuctions(t *testing.T, db *sql.DB, rules model.AuctionRules, init map[int64]model.AuctionState, ops []history.Op) checker.AuctionReport {
	t.Helper()
	snap, err := store.SnapshotAuctions(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	r := checker.CheckAuction(rules, init, ops, snap, checker.LinOptions{})
	if !r.OK {
		t.Error(r)
	}
	return r
}

// Two bidders wait on a row lock across the deadline: one arrived before it, one after. Both are late, even
// though the lock holder never changed the row.
func TestBidStampedAfterLockWait(t *testing.T) {
	rules := model.DefaultAuctionRules()
	for name, newDesign := range auctionDesigns {
		t.Run(name, func(t *testing.T) {
			db := openPG(t)
			deadline := time.Now().Add(2 * time.Second)
			init := seedAuctions(t, db, []time.Time{deadline}, time.Minute)
			holder, err := db.BeginTx(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer holder.Rollback()
			if _, err := holder.ExecContext(t.Context(), `SELECT 1 FROM auctions WHERE id = 1 FOR UPDATE`); err != nil {
				t.Fatal(err)
			}
			d := newDesign(db, rules)
			got := make(chan history.Op, 2)
			bid := func(id, amount int64) {
				go func() { got <- place(t, d, model.Bid{ID: id, Auction: 1, Bidder: id, Amount: amount}) }()
				for waiting := 0; waiting < int(id); time.Sleep(10 * time.Millisecond) {
					if err := db.QueryRowContext(t.Context(), `SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%auctions%'`).Scan(&waiting); err != nil {
						t.Fatal(err)
					}
				}
			}
			bid(1, 101)
			if time.Now().After(deadline) {
				t.Fatal("the first bid did not wait for the lock before the deadline")
			}
			time.Sleep(time.Until(deadline) + 100*time.Millisecond)
			bid(2, 500)
			if err := holder.Commit(); err != nil {
				t.Fatal(err)
			}
			ops := []history.Op{<-got, <-got}
			for _, op := range ops {
				if op.Reason != model.ReasonClosed {
					t.Errorf("bid %d: %q, want closed", op.ID, op.Reason)
				}
			}
			checkAuctions(t, db, rules, init, ops)
		})
	}
}

// 32 bidders raise ten auctions through their deadlines and extensions; the checker judges A1-A9.
func TestAuctionDesignsAroundDeadline(t *testing.T) {
	rules := model.AuctionRules{Extended: true, WindowUs: 20_000, MinInc: 1, Reserve: 10}
	for name, newDesign := range auctionDesigns {
		t.Run(name, func(t *testing.T) {
			db := openPG(t)
			start := time.Now()
			var deadlines []time.Time
			for i := range 10 {
				deadlines = append(deadlines, start.Add(time.Duration(500+150*i)*time.Millisecond))
			}
			init := seedAuctions(t, db, deadlines, 100*time.Millisecond)
			d := newDesign(db, rules)
			var next atomic.Int64
			var mu sync.Mutex
			var ops []history.Op
			var bidders sync.WaitGroup
			for range 32 {
				bidders.Go(func() {
					for end := deadlines[9].Add(300 * time.Millisecond); time.Now().Before(end); {
						id := next.Add(1)
						// half the bidders fight over the auction about to close
						a := 1 + id%10
						if id%2 == 0 {
							a = 1 + min(9, max(0, int64((time.Since(start)-500*time.Millisecond)/(150*time.Millisecond))))
						}
						op := place(t, d, model.Bid{ID: id, Auction: a, Bidder: 1 + id%32, Amount: 10 + id})
						mu.Lock()
						ops = append(ops, op)
						mu.Unlock()
					}
				})
			}
			bidders.Wait()
			r := checkAuctions(t, db, rules, init, ops)
			t.Logf("%d bids, %d accepted, %d refused as closed, %d extensions", r.Bids, r.Accepted, r.ClosedRejections, r.Extensions)
			if r.Accepted == 0 || r.ClosedRejections == 0 || r.Extensions == 0 {
				t.Error("the run did not cross the deadlines")
			}
		})
	}
}
