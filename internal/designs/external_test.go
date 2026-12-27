package designs_test

// The designs that need more than Postgres. Both wipe the server they are pointed at.

import (
	"context"
	"os"
	"testing"
	"time"

	"hotledger/internal/checker"
	"hotledger/internal/designs"
	"hotledger/internal/reconciler"
	"hotledger/internal/resp"
	"hotledger/internal/run"
	"hotledger/internal/store"
)

// Design 4: Lua in Redis (HOTLEDGER_TEST_REDIS) and the reconciler's copy in Postgres.
func TestRedisLuaAndReconciler(t *testing.T) {
	addr := os.Getenv("HOTLEDGER_TEST_REDIS")
	if addr == "" {
		t.Skip("set HOTLEDGER_TEST_REDIS to a Redis that may be flushed")
	}
	db := openPG(t)
	if err := store.Init(t.Context(), db, layout, 1, 1); err != nil {
		t.Fatal(err)
	}
	p := resp.NewPool(addr, 2)
	defer p.Close()
	if err := designs.SeedRedis(t.Context(), p, layout); err != nil {
		t.Fatal(err)
	}
	d, err := designs.NewRedisLua([]string{addr}, layout)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- reconciler.New(db, p).Run(ctx) }()
	ops, wrongReads := load(t, db, d)
	want, err := run.ReadState(t.Context(), "redislua", "", addr)
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		var n int
		if err := db.QueryRowContext(t.Context(), `SELECT count(*) FROM transfers`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n == len(want.Transfers) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("reconciled %d of %d", n, len(want.Transfers))
		}
	}
	stop()
	<-done
	got, err := store.Snapshot(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	if a, b := checker.Check(layout, ops, want), checker.Check(layout, ops, got); !a.OK || !b.OK || wrongReads != 0 {
		t.Fatalf("%d wrong total reads\nredis:\n%spostgres:\n%s", wrongReads, a, b)
	}
}

// Design 6, on a freshly formatted TigerBeetle (HOTLEDGER_TEST_TB).
func TestTigerBeetle(t *testing.T) {
	addr := os.Getenv("HOTLEDGER_TEST_TB")
	if addr == "" {
		t.Skip("set HOTLEDGER_TEST_TB to a freshly formatted TigerBeetle")
	}
	if err := designs.SeedTigerBeetle([]string{addr}, layout); err != nil {
		t.Fatal(err)
	}
	d, err := designs.NewTigerBeetle([]string{addr})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ops, _ := load(t, nil, d)
	st, err := designs.SnapshotTigerBeetle([]string{addr}, layout)
	if err != nil {
		t.Fatal(err)
	}
	// TigerBeetle's initial balances come from a mint account that the snapshot does not read.
	if r := checker.Check(layout, ops, st); !r.OK {
		t.Fatal(r)
	}
}
