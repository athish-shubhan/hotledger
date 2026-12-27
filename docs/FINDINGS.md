# What building HotLedger turned up

Things learned while building and running the lab. Each one is backed by a
run in `results/runs/` or a test. Numbers come from one 2-vCPU VM; the
direction of each effect is the finding, not the absolute value.

## 1. `ON CONFLICT DO NOTHING` turns a safe transfer into a double charge

The one-statement design relies on the idempotency `INSERT` failing for a
duplicate key, which aborts the whole statement and rolls back its debit and
credit. The obvious "fix" for duplicate-key errors in the logs, adding
`ON CONFLICT DO NOTHING`, makes the duplicate's debit and credit commit
without a record. Conservation still holds (the money moved twice, in
balance), so a sum-of-balances check misses it; per-account reconciliation
(I4) caught it on 928 accounts in a 10 s run. Run: `mutant-wallet-condupdate-onconflict`.

## 2. Kafka exactly-once stops at Kafka's edge

Kafka transactions make consume-transform-produce exactly-once inside Kafka.
A writer whose output is a Postgres transaction is outside that boundary: if
the offset is committed to Kafka separately, a crash between the database
commit and the offset commit delivers the batch again, and something else has
to refuse it. HotLedger stores the
offset in the same Postgres transaction as the balances. Two more guards sit
behind it: the transfer id is unique (a client retry can put the same command
in the log twice), and the offset row is a fence (compare-and-set against the
offset the writer expects). The `nodedupe` mutant (record deduped, effect
applied) is caught by I4 on 526 accounts.

## 3. The fence is what stops a zombie writer

A writer parked on a fetched batch and stopped past its session timeout comes
back believing it owns partitions that were reassigned. In all five zombie runs (three wallet, one
inventory, one auction) it tried to apply stale partition batches, and the
offset fence rejected every one: 2 to 4 per run, 16 in all. (The counter
`writer_fenced_batches` in `results/runs/faults-*-kafka*` adds up to 18: twice
the fence refused a batch that was retried after the Postgres crash, probably
because its commit had gone through and only the answer was lost. An earlier
version of this text counted those two as zombies.) Two side
observations: while the zombie is stopped *inside* a batch it holds the offset
row lock, so the new owner waits instead of double-applying (a liveness stall,
not a safety bug); and the first version of this fault was flaky because the
writer was sometimes stopped before it parked, which is why the orchestrator
now waits for the "parked" log line.

## 4. Redis `appendfsync everysec` can lose acknowledged writes on a process kill

Killing only the Redis process should lose nothing that Redis has already
handed to the kernel; `everysec` is usually described as bounding loss on an
OS crash or power cut. In 2 of 3 runs nothing was lost. In the third, 229
acknowledged transfers (about 20 ms of writes) were gone after the restart,
from Redis and therefore from the Postgres copy. Our reading, not
instrumented: with `everysec`, when the previous background fsync is still
running Redis postpones the AOF `write()` (for up to 2 s) but still replies to
clients, so those writes exist only in the process's memory. The VM's disk is
busy (Postgres, the AOF and the stream all fsync), which makes slow fsyncs
likely. Runs: `faults-wallet-redislua-restart-{1,2,3}`.

## 5. Redis failover loses acknowledged writes, and the durable copy goes negative

- Failover after `kill -9` of the primary: 0 lost in 3 runs, and 1
  acknowledged transfer lost in 3 runs with 5 ms of added replication
  latency. Our reading: Redis writes the replication stream and the client
  replies in the same event-loop pass, so when only the process dies the
  window is tiny.
- Partition primary from replica for 3 s, clients still writing to the
  primary, then fail over: 23,336 acknowledged transfers lost. The
  reconciler had already copied many of them to Postgres, so Redis and
  Postgres diverged (9,950 balances differ), and Redis then let accounts spend
  coins it had forgotten: 4 accounts negative in Postgres (three viewers and
  one creator; the result file says `I2 x8` because the checker that wrote it
  counted each negative account twice). The "durable" copy
  is only as correct as the fast path that decides what goes into it.
- `min-replicas-to-write 1` with `min-replicas-max-lag 1` cut the loss to
  3,999 and no negative accounts. It bounds the window; it does not close it.

## 6. A failover is visible to bidders as a linearizability violation

The auction makes the same loss concrete. In 1 of 3 Redis failover runs, 7
bids that clients had been told were accepted were missing from the promoted
replica, and the chain checker flagged 4 auctions as non-linearizable: on
auction 2 a bid of 3,709 was accepted, lost in the failover, and then a second
bidder's 3,709 was accepted too, so two bidders were each told they held the
high bid. Porcupine independently found auction 53 illegal (the other three
were too wide for it). The wallet checker reports this as "1 lost transfer";
the auction checker shows what that means to users.

## 7. After a failover, acknowledged stream entries can be stuck pending forever

The reconciler reads the stream with a consumer group and `XACK`s after the
Postgres commit. On the promoted replica, some entries were delivered (the
delivery replicated) but their `XACK`s had not, so they sat in the pending
list, and `XREADGROUP ... >` never returns pending entries. The drain never
finished. The reconciler now rescans its own pending list every 2 s
(equivalent to `XAUTOCLAIM` for a single consumer).

## 8. Escrow is the best SQL design until the stock runs out, then the worst

Escrow splits a SKU's stock over 16 slots, so orders on a hot SKU stop
queueing on one row: in the skew runs it sustained 3.3k orders/s at s = 2.0
against 1.3k for the conditional update. But after a sell out every slot is
empty, every order fails its fast path and takes the consolidation path,
which locks all 16 slots. In the flash-sale burst escrow's p99 reached 68 s,
worse than the one-row conditional update (12.8 s): 41,215 consolidations,
almost all of them to refuse an order. The fix is a sold-out hint: the total
a consolidation saw under its locks is an upper bound for an account that is
only ever debited, so later orders larger than the bound are refused without
touching the rows (still recorded under their idempotency keys). With it the
burst p99 fell to 2.4 s and 40,532 orders were refused by the hint. I11 (no
false rejection) is what makes the shortcut safe to ship: a hint that refused
an order while stock remained would show up as a lost sale.

## 9. Withdrawn: "the SQL designs refuse bids placed in time"

The first version of this finding said that 25,382 of the 34,714 bids refused
by the conditional update had been placed before the deadline, and that the
database stamped them late because they queued behind the hot row. The number
was real and the explanation was wrong.

- Every SQL design takes the time at the start of the transaction or
  statement, before it waits for the row lock. Waiting for the lock cannot
  make the stamp late.
- "Placed" was the time the load generator meant to send the bid. It has 128
  workers. When the database is slow, all of them are busy and the next bid
  waits in the generator, often until after the deadline.
- With 128 requests in flight and one to two thousand answers a second, time
  inside the database is around 0.1 s. The burst p50 was 11.2 s, so nearly all
  of the wait was in the generator.

Redis and the single writer looked fair because they were fast enough to keep
the generator from falling behind. The generator now records when each request
was due and when it was sent, and reports both. The saved runs do not have the
second time, so they cannot say how many bids were really sent in time.

Two new runs on a laptop (24 December 2026, the same burst against a local
Postgres) can (`results/late-bids/`):

| workers | refused as closed | due before the final deadline | sent before it |
|---|---|---|---|
| 128 | 40,777 | 31,529 | 27 |
| 1 | 24,679 | 15,380 | 0 |

The laptop was busy with other tests, so the totals mean nothing by themselves.
The last two columns are the point: almost every bid that looked "placed in
time" had not left the load generator yet.

This was found by reading the code against the claim, not by the checker: the
checker passed every run.

## 10. InnoDB's next-key locks turn "reserve the idempotency key" into a deadlock storm

Locking the idempotency key with `SELECT ... FOR UPDATE` before inserting it
is a common pattern. Under REPEATABLE READ (the InnoDB default) a locking read
of a missing key takes a gap lock on the gap where it would be. New ids
increase, so every transaction locks the same gap at the end of the index,
and then each one's insert waits for the others' gap locks: 30,287 deadlocks
in 30 s and 7 transfers/s, against 497/s for the same code under READ
COMMITTED (no gap locks for searches) and 573/s with a plain read of the key.
Postgres has no gap locks, so the same code is fine there.

## 11. Porcupine cannot decide a hot auction; the object's structure can

Porcupine searches for a linearization of a concurrent history; the problem
is NP-complete in general, and on a hot auction with tens of thousands of
overlapping bids it exhausted 6 GB of memory and the run was killed. A
max-register with a deadline has more structure than a general object:
accepted bids must appear in increasing amount order, which fixes the
sequence of states, and every other operation names the state it saw. That
reduces the check to a timing feasibility problem that a greedy pass decides
in O(n log n) (`internal/checker/linchain.go`). It agrees with Porcupine on
4,000 random small histories (`linchain_test.go`) and checks 280k
operations in under half a second; Porcupine still runs on every auction it
can handle.

## 12. kfake's idempotent producer state does not survive a broker kill -9

After killing and restarting the in-process broker with its data directory,
the franz-go idempotent producer got `OUT_OF_ORDER_SEQUENCE_NUMBER`, bumped its
epoch, and was then rejected with `INVALID_PRODUCER_EPOCH` on every retry;
producers stopped making progress (32 unknown outcomes, no invariant
violations). Apache Kafka snapshots producer state and rebuilds it from the
log on recovery, so this was a gap in the test broker, not in the design.

**Fixed in current kfake.** With the version now in `go.mod`, the same fault
passes: the broker is killed at 10 s and restarted at 12 s, producers resume
4.9 s after the restart, all 15,000 requests are accepted and every invariant
holds (24 December 2026):

```bash
./bin/hotledger run -design kafka -faults kill-broker@10s -duration 30s -rate 500 -out runs/kill-broker
```

## 13. The escrow fast path mostly misses for withdrawals

With 16 slots, a creator's balance per slot is small relative to a 50 to 499
coin withdrawal, so 94% of withdrawals (1,661 of 1,769 at s = 0.99) took the
consolidation path that locks all 16 slots. It did not hurt throughput
because withdrawals are 2% of traffic, but escrow pays off for bounded debits
only when debits are small relative to balance / N. Fewer slots for accounts
that are debited, or a rebalancer that keeps a reserve in one slot, would fix
it.

## 14. The single writer's in-memory work is not where its time goes

Batch planning (decode, in-batch dedupe, sort the touched accounts, apply in
log order, build the column arrays) was rewritten to reuse its buffers and to
keep balances in a dense slice indexed by the account's position in lock
order, so the apply loop does two map lookups per transfer. On a 4,000-record
batch at s = 2.0 it takes about 245 ns per transfer with no allocations,
against about 900 ns, 215 allocations and 2.3 MB per batch for the first
version, which is no longer in the repo (`go test -bench Plan ./internal/writer`
runs the current one; both are in `results/profile/plan-bench.txt`).

The CPU profile of a writer in a 36 s wallet run at s = 2.0
(`results/profile/`) puts that in proportion: the writer used 3.5 CPU-seconds
(10% of a core) to apply 78,024 transfers in 4,700 batches, about 45 us of CPU
per transfer, and batch planning was about 1% of it. Most of the rest is the
Postgres wire protocol: six statements plus `BEGIN` and `COMMIT` per batch,
each a round trip. Batches
averaged 17 transfers because each partition sees only a few hundred
commands per second at this load. On this box the design is limited by the
producers' synchronous enqueue (the broker fsyncs every produce) and then by
round trips per batch, not by the writer's CPU; the allocation work matters
when batches are large, which is exactly when the writer is busy.

## 15. Three ways this lab could report success it had not earned

A review of the harness found these. All are fixed; the saved results predate
the fixes.

- **A system that never recovers scored a 0 ms outage.** The outage was
  measured up to the last success, so no success at all meant no gap. It
  happened once, in the broker `kill -9` run (finding 12). The summary now
  says "never resumed".
- **A fault that failed to happen still counted.** If the stop command failed,
  or the load ended first, the run could pass. Now it fails.
- **Lost answers were counted per submission.** A deliberate duplicate of a
  lost transfer counted twice, so 229, 3,999 and 23,336 are upper limits.

## 16. Either the offset or the unique id is enough, and now a test says so

The design doc said that either protection alone stops a batch from being
applied twice. Nothing tested it. The crash tests now turn each one off: alone,
each survives a crash between the data and the offset, and a stale owner;
without both, the checker reports double charges. That is the gift wallet. For
auctions only the stale owner is tested with the fence on and off; the id check
is part of deciding a bid and has no off switch. Moving the offset out of the
transaction is therefore not a visible bug here, because the unique id hides
it.

## 17. The checker passed a wrong winner

A review of the code found that designs 1, 2 and 5 stamped a bid before it
waited for the lock or the log. A bid stamped after the deadline could be
decided first and refused as `closed`, and an earlier-stamped, lower bid then
won and extended the deadline. A2 and A8 accept this, because the two requests
overlap. Rule A9 (after a `closed` answer the high never changes) catches it on
a hand-written history (`auction_test.go`), and bids are now stamped in
decision order. `pg_test.go` runs 32 bidders across ten deadlines on Postgres and finds no
violation. The same test with the old stamping, tried once in a scratch copy on
Postgres 16, broke A9 43 times (row lock) and 15 times (conditional update);
that log was not saved. No client history was saved, so whether the saved auction runs
contain the case is not known.
