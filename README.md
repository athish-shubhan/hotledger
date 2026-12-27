# HotLedger

Six ways to keep a hot row correct (a gift wallet, a flash-sale stock count, a countdown auction), each under the same skewed load and faults that fit it, judged by history-based checkers: money and stock invariants, and linearizability for auctions. Modelled on live-streaming workloads; not affiliated with TikTok.

| # | design | idea |
|---|---|---|
| 1 | `rowlock`, `mysql-rowlock` | `SELECT ... FOR UPDATE`, decide in Go, insert the idempotency record |
| 2 | `condupdate`, `mysql-condupdate` | one conditional statement; the idempotency `INSERT` is the arbiter |
| 3 | `escrow` | hot accounts split into 16 slots (no auction) |
| 4 | `redislua` | a Lua script in Redis answers; a reconciler copies a Redis Stream into Postgres |
| 5 | `kafka` | one writer per partition; the offset moves in the same Postgres transaction as the data |
| 6 | `tigerbeetle` | TigerBeetle as the reference ledger (no auction) |

## Result

![fastest against what it loses](results/headline.png)

Only Redis has a replica and was given a failover. Lost answers count resent requests twice, so they are an upper limit on lost transfers. Each speed is one 30 s run on one shared 2-vCPU VM: compare designs, do not read capacity. All saved runs predate the latest fixes (auction stamping, transfer validation, checker counting) and were not repeated. Full tables: [`results/SUMMARY.md`](results/SUMMARY.md).

| fault (48 runs) | designs | saved checker verdict |
|---|---|---|
| database crash, partition, connection reset, writer `kill -9`, zombie writer, rebalance, duplicates | 1, 2, 3, 5, 6 | 0 violations (the auction rule A9 did not exist yet) |
| Redis `kill -9` (`appendfsync everysec`) | 4 | 229 answers lost in 1 of 3 runs |
| Redis failover to an async replica | 4 | 1 lost in 6 wallet runs; 7 lost and 4 auctions not linearizable in 1 of 3 auction runs |
| primary cut from its replica for 3 s, then failover | 4 | 23,336 lost, 4 accounts negative in Postgres; 3,999 and none with `min-replicas-to-write 1` |
| broker `kill -9` | 5 | 0 violations, but clients got no further answers (not so in the current `kfake`, finding 12) |

Seeded bugs (no row lock, `ON CONFLICT DO NOTHING`, no dedupe, deciding on a stale snapshot) are each caught.

## Killing the writer at every step

`internal/writer/crash_test.go` kills a real writer at six points of a batch (after the poll, the offset lock, the balance writes, the record insert, the offset update, the commit), starts another, and checks Postgres against what was sent: 0 violations for wallet and auction. With one protection off (offset in the transaction, offset fence, unique id) the wallet stays correct; with the unique id and either of the other two off, money moves twice. These tests use `kfake`, not Apache Kafka.

## Run

```bash
go test ./...                       # checkers, validation, log-order stamps; no services needed
HOTLEDGER_TEST_DSN='postgres://postgres:postgres@127.0.0.1:5432/hotledger?sslmode=disable' \
    go test ./...                   # adds the SQL designs and the writer's crash tests; wipes the database
# HOTLEDGER_TEST_REDIS=127.0.0.1:6379 and HOTLEDGER_TEST_TB=<addr> add designs 4 and 6

go build -o bin/hotledger ./cmd/hotledger
./bin/hotledger run -design escrow -skew 2.0 -duration 30s -faults pg-restart@8s -out runs/demo
bench/run_all.sh                    # everything in results/ (Linux, about 3 hours on 2 vCPUs)
```

The lab needs Go 1.26, Postgres 16, `redis-server`, and `bench/setup.sh` once for TigerBeetle and MySQL. Design and method: [`docs/DESIGN.md`](docs/DESIGN.md). Findings: [`docs/FINDINGS.md`](docs/FINDINGS.md).

## Limits

- **Not run since the latest fixes:** the MySQL, Redis and TigerBeetle paths (the Postgres designs and the writer were, on Postgres 16). The MySQL designs have no test beyond input validation, so their auction stamping fix is checked by reading only. Stamping assumes the server's clock never steps back.
- **Auctions have no closing step.** A decided bid may still be uncommitted or in the log when the deadline passes, so a result read then is not final.
- **Requests are not fully checked.** Another amount under an old idempotency key gets the first answer, and a transfer to an account that does not exist is debited and credited nowhere (the checker would report it).
- **Not Apache Kafka, not replicated.** `kfake` with one broker, so no leader change; no standby for Postgres or MySQL; one TigerBeetle replica.
- **The writer trusts the log.** If the broker loses records or the topic is recreated while Postgres keeps its offsets, new commands below the stored offset are skipped without an error.
- **Failover here is mild:** the old primary is killed before the replica is promoted, so two live primaries never happen. There is no SERIALIZABLE baseline.
