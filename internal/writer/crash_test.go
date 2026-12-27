package writer

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"hotledger/internal/checker"
	"hotledger/internal/designs"
	"hotledger/internal/history"
	"hotledger/internal/model"
	"hotledger/internal/store"
)

// These tests kill a real writer process at every point of a batch, start another one, and let the
// checker judge the result. They need Postgres: a database that may be wiped, in HOTLEDGER_TEST_DSN.

const partitions = 4

var appendTime = kfake.BrokerConfigs(map[string]string{"log.message.timestamp.type": "LogAppendTime"})

var layout = model.Layout{Viewers: 40, Creators: 6, Sem: model.SemWallet}

// TestMain runs this test binary as the writer process when it is started with HOTLEDGER_TEST_WRITER.
func TestMain(m *testing.M) {
	if os.Getenv("HOTLEDGER_TEST_WRITER") == "" {
		os.Exit(m.Run())
	}
	db, err := store.Open(os.Getenv("HOTLEDGER_TEST_DSN"), 8)
	if err != nil {
		panic(err)
	}
	auction := os.Getenv("AUCTION") == "true"
	w, err := New(Config{Brokers: []string{os.Getenv("BROKER")}, Topic: topic(auction), Group: "g", MaxPoll: 60, Name: "w", Verbose: true,
		Mutant: os.Getenv("MUTANT"), CrashAt: os.Getenv("CRASH_AT"), Auction: auction, Rules: model.DefaultAuctionRules(),
		SessionTimeout: time.Second}, db)
	if err != nil {
		panic(err)
	}
	fmt.Fprintln(os.Stderr, w.Run(context.Background()))
	os.Exit(1)
}

func topic(auction bool) string {
	if auction {
		return designs.BidTopic
	}
	return "transfers"
}

func openDB(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("HOTLEDGER_TEST_DSN")
	if dsn == "" {
		if os.Getenv("CI") != "" {
			t.Fatal("HOTLEDGER_TEST_DSN is not set in CI")
		}
		t.Skip("set HOTLEDGER_TEST_DSN to a Postgres database that may be wiped")
	}
	db, err := store.Open(dsn, 8)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if err := store.Init(t.Context(), db, layout, 1, partitions); err != nil {
		t.Fatal(err)
	}
	return db
}

type work struct {
	records []*kgo.Record
	ops     []history.Op
	init    map[int64]model.AuctionState
}

// transfers makes n gifts and withdrawals; one in ten is in the log twice.
func transfers(n int) work {
	rng := rand.New(rand.NewPCG(7, 7))
	var w work
	for id := int64(1); id <= int64(n); id++ {
		tr := model.Transfer{ID: id, Kind: model.Gift, Src: layout.Viewer(rng.Int64N(layout.Viewers)), Dst: layout.Creator(rng.Int64N(2)), Amount: 1 + rng.Int64N(20)}
		if rng.IntN(20) == 0 {
			tr.Kind, tr.Src, tr.Dst = model.Withdraw, tr.Dst, layout.Payout()
		}
		key, val := designs.EncodeTransfer(tr, time.Now().UnixNano())
		op := history.FromTransfer(tr)
		op.Invoke, op.Complete, op.Result = time.Now().UnixNano(), time.Now().UnixNano(), model.Enqueued.String()
		w.add(&kgo.Record{Topic: "transfers", Partition: int32(tr.Src % partitions), Key: key, Value: val}, op, rng.IntN(10) == 0)
	}
	return w
}

func bids(n int) work {
	rng := rand.New(rand.NewPCG(8, 8))
	w := work{init: map[int64]model.AuctionState{}}
	end := time.Now().Add(time.Hour).UnixMicro()
	for a := int64(1); a <= 4; a++ {
		w.init[a] = model.AuctionState{ID: a, DeadlineUs: end, HardEndUs: end + 1e7}
	}
	for id := int64(1); id <= int64(n); id++ {
		now := time.Now()
		b := model.Bid{ID: id, Auction: 1 + rng.Int64N(4), Bidder: 1 + rng.Int64N(50), Amount: 10 + id/2 + rng.Int64N(10)}
		key, val := designs.EncodeBid(b, now.UnixNano())
		op := history.Op{ID: id, Kind: "bid", Auction: b.Auction, Bidder: b.Bidder, Amount: b.Amount, Result: "unknown",
			Invoke: now.UnixNano(), Complete: now.Add(time.Hour).UnixNano()}
		w.add(&kgo.Record{Topic: designs.BidTopic, Partition: int32(b.Auction % partitions), Key: key, Value: val}, op, rng.IntN(10) == 0)
	}
	return w
}

func (w *work) add(r *kgo.Record, op history.Op, twice bool) {
	w.records, w.ops = append(w.records, r), append(w.ops, op)
	if twice {
		again := *r
		op.Dup = true
		w.records, w.ops = append(w.records, &again), append(w.ops, op)
	}
}

// startWriter runs one writer process; its log goes to the test log if the test fails.
func startWriter(t *testing.T, broker string, auction bool, crashAt, mutant string) *exec.Cmd {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), "HOTLEDGER_TEST_WRITER=1", "BROKER="+broker, fmt.Sprintf("AUCTION=%v", auction), "CRASH_AT="+crashAt, "MUTANT="+mutant)
	var log strings.Builder
	cmd.Stderr = &log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cmd.Process.Kill()
		cmd.Wait()
		if t.Failed() {
			t.Logf("writer (crash at %q):\n%s", crashAt, log.String())
		}
	})
	return cmd
}

// crashAndRecover puts w in the log, runs a writer that dies at crashAt, then one that does not, and
// returns once every record is accounted for.
func crashAndRecover(t *testing.T, db *sql.DB, w work, auction bool, crashAt, mutant string) {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(partitions, "transfers", designs.BidTopic, designs.ReplyTopic),
		kfake.GroupMinSessionTimeout(100*time.Millisecond), appendTime)
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	broker := cluster.ListenAddrs()[0]
	cl, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := cl.ProduceSync(t.Context(), w.records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if auction {
		if err := store.SeedAuctions(t.Context(), db, slices.Collect(maps.Values(w.init))); err != nil {
			t.Fatal(err)
		}
	}

	first := startWriter(t, broker, auction, crashAt, mutant)
	died := make(chan error, 1)
	go func() { died <- first.Wait() }()
	select {
	case err := <-died:
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != CrashExit {
			t.Fatalf("the writer ended with %v, not at the crash point %s", err, crashAt)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("the crash point %s was never reached", crashAt)
	}

	startWriter(t, broker, auction, "", mutant)
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		var done int
		if err := db.QueryRowContext(t.Context(), `SELECT sum(next_offset) FROM partition_offsets`).Scan(&done); err != nil {
			t.Fatal(err)
		}
		if done == len(w.records) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d log records accounted for", done, len(w.records))
		}
	}
}

func checkTransfers(t *testing.T, db *sql.DB, w work) checker.Report {
	t.Helper()
	st, err := store.Snapshot(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	recorded := map[int64]bool{}
	for _, tr := range st.Transfers {
		recorded[tr.ID] = true
	}
	sameIDs(t, w, recorded)
	return checker.Check(layout, w.ops, st)
}

func checkBids(t *testing.T, db *sql.DB, w work) {
	t.Helper()
	snap, err := store.SnapshotAuctions(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	recorded := map[int64]bool{}
	for _, b := range snap.Bids {
		recorded[b.ID] = true
	}
	sameIDs(t, w, recorded)
	r := checker.CheckAuction(model.DefaultAuctionRules(), w.init, w.ops, snap, checker.LinOptions{})
	if !r.OK || r.Accepted == 0 {
		t.Error(r)
	}
}

func sameIDs(t *testing.T, w work, recorded map[int64]bool) {
	t.Helper()
	sent := map[int64]bool{}
	for _, op := range w.ops {
		sent[op.ID] = true
	}
	if !maps.Equal(sent, recorded) {
		t.Errorf("%d ids in the log, %d recorded", len(sent), len(recorded))
	}
}

func TestWriterKilledAtEveryPoint(t *testing.T) {
	for _, point := range CrashPoints {
		t.Run("wallet/"+point, func(t *testing.T) {
			db, w := openDB(t), transfers(400)
			crashAndRecover(t, db, w, false, point, "")
			if r := checkTransfers(t, db, w); !r.OK {
				t.Error(r)
			}
		})
		t.Run("auction/"+point, func(t *testing.T) {
			db, w := openDB(t), bids(400)
			crashAndRecover(t, db, w, true, point, "")
			checkBids(t, db, w)
		})
	}
}

// The offset in the transaction and the unique id both stop a batch from being applied twice after a
// crash. Either one is enough; without both, money moves twice.
func TestOffsetAndUniqueIDEachCoverACrash(t *testing.T) {
	for _, c := range []struct {
		mutant, crashAt string
		ok              bool
	}{
		{"offset-outside-txn", CrashBetween, true},
		{"nodedupe", CrashAfterOffset, true},
		{"offset-outside-txn,nodedupe", CrashBetween, false},
	} {
		t.Run(c.mutant, func(t *testing.T) {
			db, w := openDB(t), transfers(400)
			if strings.Contains(c.mutant, "nodedupe") {
				w = withoutDuplicates(w) // the crash is the only source of a second application
			}
			crashAndRecover(t, db, w, false, c.crashAt, c.mutant)
			expectVerdict(t, checkTransfers(t, db, w), c.ok)
		})
	}
}

// A writer that lost its partition still holds a batch the new owner has already applied.
func TestFenceAndUniqueIDEachStopAStaleOwner(t *testing.T) {
	for _, c := range []struct {
		mutant string
		ok     bool
		fenced int64
	}{
		{"", true, 1},
		{"nodedupe", true, 1},
		{"nofence", true, 0},
		{"nofence,nodedupe", false, 0},
	} {
		t.Run("mutant="+c.mutant, func(t *testing.T) {
			db, w := openDB(t), withoutDuplicates(transfers(300))
			batch := w.onePartition()
			cfg := Config{Topic: "transfers", Mutant: c.mutant}
			stale, current := owner(t, db, cfg), owner(t, db, cfg)
			if err := current.applyBatch(t.Context(), 0, batch); err != nil {
				t.Fatal(err)
			}
			err := stale.applyBatch(t.Context(), 0, batch[:100])
			if c.fenced > 0 && !errors.Is(err, errFenced) || c.fenced == 0 && err != nil {
				t.Fatalf("stale batch: %v", err)
			}
			if got := stale.fenced.Load(); got != c.fenced {
				t.Errorf("fenced %d batches, want %d", got, c.fenced)
			}
			expectVerdict(t, checkTransfers(t, db, w), c.ok)
		})
	}
}

// The same for bids. With the fence off, the recorded decisions must be enough.
func TestStaleOwnerCannotDecideBidsAgain(t *testing.T) {
	for _, c := range []struct {
		mutant string
		fenced int64
	}{{"", 1}, {"nofence", 0}} {
		t.Run("mutant="+c.mutant, func(t *testing.T) {
			db, w := openDB(t), withoutDuplicates(bids(300))
			if err := store.SeedAuctions(t.Context(), db, slices.Collect(maps.Values(w.init))); err != nil {
				t.Fatal(err)
			}
			batch := logged(t, w.onePartition())
			cfg := Config{Topic: designs.BidTopic, Mutant: c.mutant, Auction: true, Rules: model.DefaultAuctionRules()}
			stale, current := owner(t, db, cfg), owner(t, db, cfg)
			if err := current.applyBidBatch(t.Context(), 0, batch); err != nil {
				t.Fatal(err)
			}
			err := stale.applyBidBatch(t.Context(), 0, batch[:100])
			if c.fenced > 0 && !errors.Is(err, errFenced) || c.fenced == 0 && err != nil {
				t.Fatalf("stale batch: %v", err)
			}
			if got := stale.fenced.Load(); got != c.fenced {
				t.Errorf("fenced %d batches, want %d", got, c.fenced)
			}
			if got := stale.applied.Load(); got != 0 {
				t.Errorf("the stale owner decided %d bids", got)
			}
			checkBids(t, db, w)
		})
	}
}

// onePartition is the whole log as one batch of partition 0.
func (w *work) onePartition() []*kgo.Record {
	for i, r := range w.records {
		r.Partition, r.Offset = 0, int64(i)
	}
	return w.records
}

// logged sends one partition's records through a broker and returns them as a writer reads them, stamped.
func logged(t *testing.T, recs []*kgo.Record) []*kgo.Record {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, designs.BidTopic), appendTime)
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ConsumeTopics(designs.BidTopic))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := cl.ProduceSync(t.Context(), recs...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	var out []*kgo.Record
	for len(out) < len(recs) {
		fs := cl.PollFetches(t.Context())
		if err := fs.Err(); err != nil {
			t.Fatal(err)
		}
		out = append(out, fs.Records()...)
	}
	return out
}

// owner is a writer that believes it owns partition 0 from offset 0.
func owner(t *testing.T, db *sql.DB, cfg Config) *Writer {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1")) // no broker: replies are best effort, and fencing only tells it where to seek
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return &Writer{cfg: cfg, db: db, cl: cl, replies: cl, next: map[int32]int64{0: 0}}
}

func withoutDuplicates(w work) work {
	out := work{init: w.init}
	for i, op := range w.ops {
		if !op.Dup {
			out.add(w.records[i], op, false)
		}
	}
	return out
}

func expectVerdict(t *testing.T, r checker.Report, ok bool) {
	t.Helper()
	if r.OK != ok {
		t.Errorf("checker OK = %v, want %v\n%v", r.OK, ok, r)
	}
}
