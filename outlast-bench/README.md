# outlast-bench

Benchmarks of outlast against the measures in the Direction section of [AGENTS.md](../AGENTS.md). Not published.

`cargo run --release -p outlast-bench` starts PostgreSQL in containers, so Docker must run. It runs each mode of waking an outbox dispatcher under two loads and prints, for each run, publish and end-to-end throughput and the latency from `publish` to `Transport::send`, then the median and range over the rounds.

| Variable | Meaning | Default |
| --- | --- | --- |
| `ROUNDS` | Rounds of each mode. The order of the modes rotates each round. | 1 |
| `LOAD` | `trickle` or `burst` to run one load only | both |

| Load | What it does |
| --- | --- |
| trickle | One producer publishes 300 messages, one every 20 ms |
| burst | Eight producers publish 1500 messages each, as fast as they can |

| Mode | How a dispatcher learns of a new message |
| --- | --- |
| poll | It polls every 500 ms, the default `poll_interval` |
| poll-5ms | It polls every 5 ms |
| trigger | A statement trigger on the outbox calls `pg_notify` in the publishing transaction |
| trig-nowake | The trigger notifies, but the dispatcher ignores it: the cost of the notify alone |
| after-commit | The producer sends `pg_notify` after each commit |
| library | `outbox::wake_on_notify` beside each dispatcher, and `outbox::Notifier::notify` after each commit |
| coalesced | The producer asks a task of its process to notify, which keeps at most one notify in flight |

`cargo run --release -p outlast-bench --bin compare` runs the same loads against the best player that sits on PostgreSQL alone and was faster than outlast in some measure, pgmq, each on a fresh server of the same image, with two workers of 16 at a time and a row of business data written in each publishing transaction:

| System | What it does |
| --- | --- |
| outlast-poll-500 | Two dispatchers with the default `DispatcherConfig` but polling every 500 ms, the old default |
| outlast-poll-100, outlast-poll-50 | The same, polling every 100 ms (the default) or 50 ms |
| outlast-extend | The same as outlast-poll-100 with `extend_up_to` set to 600 s. Short sends measure the cost of tracking them before any renewal is due |
| outlast-notify | Polling every 500 ms, with `outbox::wake_on_notify` and `outbox::Notifier::notify` after each commit |
| pgmq | [pgmq](https://github.com/pgmq/pgmq) 1.13.2 installed from its SQL file in `competitors/pgmq`: `pgmq.send` in the transaction, two consumers that call `pgmq.read_with_poll` for 16 messages with its default 100 ms poll, then one `pgmq.delete` for what they read |

The load idle publishes nothing for 10 s and reports the commits, WAL and flushes of each second: what waiting costs. `SYSTEMS`, a comma-separated list of the names above, runs some systems only.

`commits/msg` is the count of transactions the server committed during a run, `xact_commit` of `pg_stat_database`, divided by the messages: it counts the publishing transactions, the claims, the deletes and the polls that found nothing. `wal B/msg` is the WAL the server wrote, `wal_bytes` of `pg_stat_wal`, and `fsyncs/msg` the flushes of WAL to disk, `fsyncs` of `pg_stat_io`, each divided by the messages: a commit that wrote nothing flushes nothing, so these say what the commits cost the disk. The plain pgmq reader does not enforce key order. The two loads below use its FIFO reader.

## Outbox contention and restart

Run `make bench BENCH=restart` with Docker or select the Bench job
`compare` with load `all`. The [drill](src/bin/restart.rs) starts a new
PostgreSQL server for each case and rotates the order over three rounds.

Eight producers each commit 40 transactions. Each transaction credits a
wallet and publishes one message. With one wallet the update serializes
all producers. With eight wallets each producer has its own row. Sharing
a message key still serializes publication until commit. With eight keys
each producer also has its own key. Use separate keys only when the
application needs no order between them.

The drill records each ID after publish while the key lock is still held.
After all producers commit, it refuses the first send, retries immediately,
then drops the dispatcher future after the receiver commits and before
the acknowledgement. A replacement uses the same consumer name and a
fresh dispatcher. Attempt three must find the original ID in the inbox.
The receiver writes its inbox record and effect in one transaction. The
drill checks the total credited, every effect and every acknowledgement
against the recorded IDs in order per key, and an empty outbox.

Local arm64, PostgreSQL 18.7, outlast at 0436b08. Times in ms are the
median and range of three per-run p50 values. The command also prints
p95 and p99. The transaction includes begin, both calls, recording the ID
and commit. These are elapsed times including database work and network
round trips. The three cases help locate contention without timing a lock
directly.

| Wallets | Keys | Update | Publish | Transaction |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 3.37 (3.20-4.60) | 0.30 (0.29-0.40) | 4.39 (4.19-6.03) |
| 8 | 1 | 0.31 (0.31-0.32) | 2.58 (2.53-2.60) | 3.62 (3.54-3.62) |
| 8 | 8 | 0.48 (0.43-0.48) | 0.47 (0.43-0.48) | 2.04 (1.91-2.14) |

All nine runs applied 320 messages each. Recovery took 509.5 ms at the
median (497.6-512.5 ms) from interruption to confirmation of the retried
message. The 500 ms lease started before the receiver committed. The
replacement polls at 20 ms when idle. The drill simulates a lost reply
inside one process. It excludes process startup, external brokers and
the time to drain the rest of the queue from the recovery measurement.

## Repeated keys

Run `LOAD=hot SYSTEMS=outlast-poll-100,pgmq-fifo ROUNDS=5 make bench BENCH=compare` and repeat with `LOAD=uniform`, `LOAD=pair` and `LOAD=eight`. Eight producers publish 400 messages each without pauses. Each producer visits all 64 keys in the uniform load. Each key gets 50 messages. In the pair load each producer alternates between two keys, for 1,600 messages per key. With `LOAD=eight` each producer visits all eight keys, for 400 messages per key. In the hot load one key gets 80% of the messages and the rest rotate across 63 keys.

Both systems update the same wallet row for a key before publishing. The balance returned by that update numbers the messages of the key in commit order. The pair of key and balance identifies a message. The run fails if the receiver sees a gap, repeat or inversion, or if the total differs. The shared row serializes publishers of a key. This run cannot tell how they order commits without that lock.

Only these loads use `pgmq-fifo`. It sends the key in the `x-pgmq-group` header and reads at most one message per group with `read_grouped_head_with_poll`. The other loads still use `pgmq`. Both readers poll every 100 ms and delete each batch after receipt.

Each ordered run prints the number checked, receipts per second from producer startup through the last receipt, and p95 alongside the usual p50 and p99. The hot load also prints p99 for the hot key and the remaining keys separately. Latency starts after the wallet update, before enqueue, and ends at receipt. It includes the publishing commit but excludes waiting for the wallet lock and acknowledging delivery.

With `LOAD=pair` on arm64 and PostgreSQL 18.7, three rounds in rotating
order gave these medians and ranges. The baseline is 0436b08 running the
same load. The two-key claim looks up the oldest ID for each key before
checking eligibility. All nine runs checked 3,200 receipts in key order.

| Claim | Receipts/s | p50 ms | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: |
| Baseline | 361 (357-362) | 4514.9 | 7121.9 | 7201.5 (7190.2-7212.6) |
| Two-key claim | 891 (885-928) | 1251.9 | 1812.0 | 1872.8 (1778.0-1892.3) |
| pgmq FIFO | 278 (266-408) | 2823.8 | 9521.5 | 9555.3 (5131.4-10156.5) |

The gain was in draining the queue. Median publishes/s went from 1,923
to 1,894. With three or more keys that version still checked for earlier
messages as it scanned. The uniform load went from 3,007 to 3,023 receipts/s.
In the hot load, p99 for the other keys went from 65.5 to 69.7 ms.

At 4c21bf0 the dispatcher could use the (key, id) index to find
the oldest message of each of up to eight keys. It stopped at the ninth
and used the general claim over the whole queue if it found one. This
bounds the number of index lookups before that claim on a large set of
keys. The cutoff is an internal choice for this workload.

Three rounds on arm64 and PostgreSQL 18.7 in rotating order gave these
medians and ranges. The baseline is the two-key claim at 48d0504 with
the eight-key load. Each run checked 3,200 receipts in key order.

| Claim | Receipts/s | p50 ms | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: |
| Two-key claim | 1473 (1437-1579) | 738.4 | 1074.4 | 1078.3 (930.5-1162.1) |
| Up to eight keys | 2599 (2545-2644) | 185.5 | 255.0 | 261.1 (250.4-278.3) |
| pgmq FIFO | 661 (654-2637) | 1899.6 | 3905.8 | 3914.2 (170.0-3925.5) |

In the same comparison, median receipts/s went from 929 to 937 with
two keys and from 2,977 to 2,993 with 64 uniform keys. The uniform p99
went from 78.2 to 79.8 ms. With one hot key, receipts/s went from 589
to 635 while publishes/s went from 1,390 to 1,335. Three rounds give
limited evidence for small differences.

### Around the key limit

Run `LOAD=nine SYSTEMS=outlast-poll-100,pgmq-fifo ROUNDS=4 make bench BENCH=compare`.
Repeat with `eight`, `sixteen`, `seventeen`, `thirty-two`, `thirty-three`,
`uniform` and `hot`. Each numbered load starts producer p at key p and
cycles through the named number of keys. Each producer sends 400 messages,
so counts per key for that producer can differ by one. The 64-key
uniform load keeps its original starting offsets.

Four rounds on arm64 with PostgreSQL 18.7 rotated the starting system
each round. These are medians of the p99 in ms and the range of the four
runs. All 128 runs checked 3,200 receipts in key order. The three outlast
builds used the same workload and varied only the number of keys checked
by index before falling back to the general claim. The baseline is
cb05ab7 with these loads. The 16-key build stopped at the 17th key.

| Load | 8 keys (baseline) | 16 keys | 32 keys | pgmq FIFO |
| --- | ---: | ---: | ---: | ---: |
| eight | 321.9 (281.3-377.2) | 303.8 (288-321) | 291.2 (285.3-403.2) | 1924.3 (1198.1-3649.7) |
| nine | 748.5 (566.2-792.5) | 173.7 (170.6-200.4) | 196.2 (176.3-274.5) | 2084.0 (103-3955.1) |
| sixteen | 87.4 (84.2-92.3) | 94.2 (92.1-97.2) | 91.3 (83-105.3) | 96.1 (67.4-105.6) |
| seventeen | 94.5 (84.5-96.4) | 96.6 (89.2-100.7) | 94.7 (91.8-101.1) | 105.8 (104-108.7) |
| thirty-two | 100.6 (96.2-116.6) | 94.7 (83.5-103.7) | 98.6 (95.9-99.9) | 110.2 (107-116.8) |
| thirty-three | 94.1 (93.3-94.9) | 95.0 (87.8-100.4) | 93.3 (93.1-96.3) | 103.8 (103.1-108.2) |
| uniform | 84.6 (81.6-85.6) | 85.0 (82.6-88.2) | 85.2 (74.7-87.6) | 79.0 (76.5-98.4) |
| hot | 2808.3 (2702.3-2893.1) | 2859.1 (2573.2-3360.3) | 2863.4 (2715.8-3156.1) | 10847.9 (6438.9-11181.9) |

With nine keys the 32-key build raised median receipts/s from 1,793
(1,521-1,960) to 2,596 (2,174-2,779). Median p50 fell from 501 to 137 ms
and p95 from 745 to 193 ms. The 16-key build also helped. We chose 32
because it kept the claim under 1,000 block accesses even with 20,000
messages behind a blocked head and up to 31 other keys
([`tests/statements.rs`](../outlast/tests/statements.rs)).

The extra index searches cost work on larger queues. With 33 keys
the general claim still ran. In the hot load p99 rose about 2% while
p99 for the other keys went from 66.4 to 62.9 ms. With 17 keys median
receipts/s fell from 2,896 to 2,738 with one run at 1,371. Four runs
give little evidence for small differences. These loads measure a
publishing burst. They do not bound delay behind an arbitrary backlog.

### Sustained writes behind a busy key

Run `LOAD=sustained SYSTEMS=outlast-poll-100,pgmq-fifo ROUNDS=4 make bench BENCH=compare`.
Before workers start, commit 2,400 messages on one key. Then three
producers keep writing to that key while a fourth sends probes across
eight other keys. Each sends 600 messages and pauses 5 ms between
transactions. Slower commits reduce the arrival rate.

The run checks the sequence and count for each key across all 4,800
messages and checks that the queue is empty after shutdown. The count
before initial drain includes probes received before the 2,400th receipt
on the busy key. Probe percentiles include all 600 probes, including
late ones. Drain time runs from the last producer finishing its last
publish to the final receipt, or zero if all receipts came first.
It excludes the final acknowledgement and shutdown. Overall rates
include the initial fill and worker startup.

Four alternating rounds on arm64 with PostgreSQL 18.7 gave these medians
and ranges in milliseconds. Each median averages the middle two per-run
values. Both systems received all 600 probes before the initial backlog
drained in each round.

| System | Probe p50 | Probe p95 | Probe p99 | Drain after publishing |
| --- | ---: | ---: | ---: | ---: |
| outlast-poll-100 | 3.2 (2.9-3.8) | 5.5 (4.6-13.8) | 7.5 (6.2-22.7) | 5686.6 (4503.6-8416.3) |
| pgmq-fifo | 55.9 (9.8-495.9) | 919.4 (765.0-1766.4) | 1020.3 (976.0-1951.7) | 34455.7 (30356.1-37793.2) |

These are local measurements of a finite backlog with a fast receiver.
A handler that blocks, other traffic and a longer backlog can change the
result. No latency threshold is enforced by CI.

## Deadline comparison

`cargo run --release -p outlast-bench --bin deadlines` compares the deadlines of outlast with pgmq messages sent with a delay. Each scheduling transaction inserts a row of business data, and each handler updates it: outlast in the transaction that ends the deadline, pgmq in one transaction with `pgmq.delete` for each batch it read.

| Load | What it does |
| --- | --- |
| immediate | One producer commits 300 deadlines due immediately, pausing 20 ms between them |
| spread | One producer schedules 300 deadlines, one every 20 ms, each due 1 s later |
| backlog | As spread, over 500,000 deadlines or messages already waiting, due in an hour and analyzed before the run |
| wave | Eight producers schedule 1500 deadlines each, all due at the same moment 10 s after the start |

| System | What it does |
| --- | --- |
| outlast-2-1s | Two processes, one `DeadlineWorker` each, polling every second, the old default |
| outlast-2 | Two processes, one `DeadlineWorker` each, with the default `WorkerConfig` |
| notify-2, notify-2-1s | Two workers, each with a LISTEN connection, polling every 100 ms or 1 s. One shared notifier signals after each commit |
| notify-2c4b16 | Like outlast-2c4b16 with a listener per worker and a shared notifier |
| outlast-2x16 | Two processes, 16 workers each on one pool: as many deadlines at once as pgmq |
| outlast-2c16 | Two processes, one `DeadlineWorker` each, with `concurrency` 16 |
| outlast-2b16 | Two processes, one `DeadlineWorker` each, with `batch` 16: 32 deadlines at once in two transactions, as pgmq |
| outlast-2c4b16 | Two processes, one `DeadlineWorker` each, with `concurrency` 4 and `batch` 16: 128 deadlines at once in eight transactions, as pgmq-c4 |
| pgmq | Two consumers of 16 at a time, as in `compare` |
| pgmq-c4 | Eight consumers of 16 at a time, four in each process |

The Bench workflow runs the following comparisons with `job=deadline-wake`. Run `LOAD=immediate SYSTEMS=outlast-2,notify-2,notify-2-1s,pgmq ROUNDS=5 make bench BENCH=deadlines`. With `MEASURE_IDLE=1`, outlast also counts claim statements across both workers over ten idle seconds with `pg_stat_statements`. Run `LOAD=wave ANALYZE=1 SYSTEMS=outlast-2c4b16,notify-2c4b16,pgmq-c4 ROUNDS=5 make bench BENCH=deadlines` to compare rates from the common due time through the last handler write. After shutdown each wallet must have been debited once.

`late` is the time from the due time to the end of the handler's write, before the deadline is deleted and its transaction commits, for every system. Both times are read from the clock of the database: the due time from `now()` where the deadline is scheduled, and the end of the write from `clock_timestamp()` in the statement that writes. The clock of the benchmark process takes no part, so a gap between it and the database does not move the numbers.

River ran in an earlier version of this harness (pull request #25 and the one that removed it). It was behind pgmq in every measure of both binaries, and behind or level with outlast at the same concurrency, so it is no longer run: the harness keeps the players that outlast has yet to beat.

`SYSTEMS` takes a comma separated list of the names above and runs only those. With `STATEMENTS` set, each run of `deadlines`, and of `compare` from its start, starts its server with `pg_stat_statements`, tracking nested statements too, and prints the statements that took the most time on the server after it, with their calls, time, rows and buffers: for the wave it counts from the moment the producers finish, so it shows what draining the wave costs. The time is the server's alone, planning included; the round trips and the commits wait on the disk are not in it. With `ANALYZE` set, each run analyzes every table once the producers finish, as autovacuum would on a server that runs for longer than a run does. Without it the planner of outlast's claim has no statistics of the deadlines it filters by kind, guesses that few of them match, and sorts every due deadline at each claim in place of reading the first ones of the index; pgmq keeps one table for each queue and filters nothing out, so it does not meet this.

The [Bench workflow](../.github/workflows/bench.yml) runs it on a GitHub runner by hand, so that numbers come from a machine with nothing else on it. Compare numbers only within one run.

`make bench` runs every benchmark of this crate in turn, and `make bench BENCH=parts` one of them. The Bench workflow takes the name of one job to run.

## What is not compared

Debezium, MassTransit, NServiceBus, Temporal, Restate, Marten and Axon have no numbers here. Each needs a server, a broker or another runtime beside PostgreSQL, so a number would measure that as much as the tool.

## Parts

`cargo run --release -p outlast-bench --bin parts` compares the inbox, a step of a saga, the event store and projections with the SQL a team would write by hand for the same job on the same server. Eight workers run 2000 operations each, every operation in its own transaction. It prints the rate, p50, p95 and p99 of each operation, and from `pg_stat_statements` and `pg_stat_database` the statements the server ran, the commits and the WAL for each operation. With `STATEMENTS` set it prints the statements of each part too. `PARTS`, a comma-separated list of `inbox`, `saga` and `events`, runs some of them only.

| Part | outlast | Hand-written SQL |
| --- | --- | --- |
| inbox | `inbox::receive`, then a business insert when it returns `First`; one id in ten repeats the last one | One statement: an insert into a table of ids with `ON CONFLICT DO NOTHING` and the business insert from what it returned. `none` is the business insert alone |
| saga | `saga::deliver` of a new message to one of 50 instances of each worker: a new state, one effect that writes a row of business data, and one command | Two statements: the id of the message and the locked state, then the new state, the business row and the command. It takes no lock on the key of the command, keeps no version and no deadline |
| append-1, append-10 | `events::append` of 1 or 10 events with `Expected::Version`, over 50 streams of each worker | One insert of the events at the next versions, with a unique key on stream and version |
| read_all | `events::read_all` through every event, 1000 at a time | `WHERE n > $1 ORDER BY n LIMIT 1000` on an identity column |
| catch-up | A `Runner` of a projection that counts the events of each stream, `batch` 100, with `together` false (`outlast-each`) and true (`outlast-tgthr`) | A loop that locks its position, reads 100 events, counts them and moves the position, in one transaction |
| live | A `Runner` polling every 1 s or 50 ms while one stream gets 300 appends 20 ms apart; latency from the append, before its commit, to the apply | |

The hand-written SQL is a floor, not an equal: it checks no expected version, does not tell a repeated append from a conflict, does not refuse an event id used before, and its `n` is the order of the inserts, not of the commits, so a reader can pass an event that commits later. outlast does each of these, which LIMITS.md and GUARANTEES.md describe, and the rows say what they cost.

Run [50222594721](https://github.com/chrysaor/outlast/actions/runs/50222594721) of the Bench workflow, on `ubuntu-latest` with 4 CPUs, on 2026-12-18:

| Part | outlast | Hand-written SQL | Gap |
| --- | --- | --- | --- |
| inbox | 6,783/s, p99 1.59 ms | 7,909/s, p99 1.39 ms | 1.17x: one more statement for each message |
| append-1 | 3,157/s, p99 14.2 ms | 8,367/s, p99 1.25 ms | 2.65x: one more statement and round trip for the head of the stream |
| append-10 | 2,418/s, p99 18.3 ms | 5,701/s, p99 2.03 ms | 2.36x: the head, and a savepoint around the insert in a transaction |
| read_all | 347,044 events/s | 708,649 events/s | 2.04x: every column of the event, and the filter on the oldest open transaction |
| catch-up, `together` | 6,098 events/s | 6,679 events/s | 1.10x |
| catch-up, each event | 1,104 events/s | | A transaction and a position write for each event |
| live, poll 50 ms | p50 28 ms, p99 54 ms | | Half the poll on average, as a poll gives |

A step of a saga was measured later, in run [51392812741](https://github.com/chrysaor/outlast/actions/runs/51392812741) on 2026-12-24: 3,327/s, p99 3.64 ms, against 4,492/s, p99 2.60 ms, of the hand-written SQL, 1.35x. outlast sent five statements for it, one for each thing it writes and one for the lock. The next version sent four, with the message and the lock in one. Run [51399184306](https://github.com/chrysaor/outlast/actions/runs/51399184306) ran both forms in turns, eight rounds for each delay that `tc netem` added on the way to the database, and these are the medians of p50. The saving is a round trip, so it needs a database that is a network away:

| Delay added | Five statements | Four statements |
| --- | --- | --- |
| None, the database on the same machine | 2.51 ms | 2.71 ms |
| 0.3 ms | 4.59 ms | 4.38 ms |
| 1 ms | 10.84 ms | 9.80 ms |

### Cost of protecting a saga step

Run `PARTS=saga make bench BENCH=parts`. On arm64 with PostgreSQL 18.7
we alternated the order of the old and new builds over four pairs of
runs. Each run measured 16,000 steps and then the hand-written SQL.
The table gives medians and ranges. The SQL has eight samples.

| Build | Statements per step | Steps/s | p50 ms | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Before (19e23bc) | 4 | 890.5 (683-1323) | 7.82 (5.19-10.14) | 16.64 (11.06-22.90) | 26.17 (17.33-34.60) |
| With savepoint | 6 | 588.5 (537-701) | 12.05 (10.02-13.41) | 25.05 (20.28-26.57) | 36.71 (32.54-37.99) |
| Hand-written SQL | 2 | 931 (802-1386) | 7.18 (4.85-8.69) | 16.60 (11.23-18.95) | 25.55 (17.41-30.31) |

The savepoint and release add two round trips. Median throughput fell
34% here. The wide ranges make the size of the cost uncertain. Neither
the old build nor the hand-written SQL protects a caller that drops
the step midway and then commits the surrounding transaction. The
savepoint protects all writes on the connection across application
effects that can await arbitrary database operations.

### Recovering saga throughput

Run `PARTS=saga make bench BENCH=parts` for `deliver`. Set
`SAGA_OWNED=1` for `deliver_owned`. Both use the same caller commit.
The last command of this step now shares the state update. Passing
the transaction by value also saves the savepoint and its release.
Only do this if earlier writes can roll back with the step.

Separate runs on one arm64 host were noisy. Each entry below gives
the medians of four runs of 16,000 steps, alternating builds, with
hand-written SQL after each run. The first series compared the two
borrowed calls. The second included the owned call.

| Series | Build | Steps/s | p50 ms | p95 ms | p99 ms |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | 77ba5ca | 624.5 | 11.48 | 22.645 | 32.10 |
| 1 | deliver | 703.5 | 10.015 | 21.64 | 32.87 |
| 1 | Hand-written SQL (8 runs) | 1017.5 | 6.80 | 14.74 | 22.61 |
| 2 | 77ba5ca | 743 | 9.42 | 19.68 | 30.055 |
| 2 | deliver | 530.5 | 13.28 | 28.925 | 47.71 |
| 2 | deliver_owned | 802.5 | 8.545 | 18.565 | 30.445 |
| 2 | Hand-written SQL (12 runs) | 1007 | 7.055 | 14.35 | 22.02 |

To shorten the time between comparisons, a local harness ran the
`parts` saga workload on one pool with the same 400 instances. It
linked rc.2, 77ba5ca and this build side by side. Each block ran
8 workers x 250 steps. After one warm-up round, 12 rounds rotated
the four labels through positions 0, 1, 3, 2 by adding the round
number modulo four. Labels 0 through 3 are the rows below in order.
These are medians of block results, including the median of the p99s.

| Path | Statements | Steps/s (range) | p50 ms | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| rc.2 (no protection against a partial commit) | 4 | 1131.5 (532-1347) | 6.325 | 11.815 | 15.81 |
| 77ba5ca | 6 | 939 (284-1156) | 7.57 | 13.69 | 19.57 |
| deliver | 5 | 1150.5 (271-1356) | 6.575 | 10.515 | 14.725 |
| deliver_owned | 3 | 1287.5 (760-1565) | 5.79 | 10.40 | 15.93 |

Against 77ba5ca, throughput rose in 11 of 12 rounds for `deliver`
and all 12 for `deliver_owned`. The p99 fell in 8 and 10 respectively.
The statement savings are repeatable. The longer runs disagree on
throughput and show no consistent p99 gain. Measure on your own load.

Before #45 and #46 the head of `append` ran on a plan that PostgreSQL kept from the first appends on an empty store, which read the whole table for the event ids: on the same machine an append of ten events took a p99 of 25 to 81 ms and grew with the store.

## Rebuild a projection

Run `make bench BENCH=rebuild` or select `job=parts` in Bench.
The [benchmark](src/bin/rebuild.rs) uses a page total per book. Each
book depends only on its own stream. Keep a model that needs the order
of events across streams on one runner.

1. Append 16 events to each of 64 books on disposable PostgreSQL.
   Rebuild from the beginning with one, two and four parts. Each layout
   has fresh cursors and its own rows keyed by model and book. Each part
   reads all 1,024 events in pages of 64 and updates only its books, one
   upsert per event, with `together` enabled. Parts run concurrently.
2. Append two more events per book. Let part zero process one page, then
   either release its lease or drop its runner between pages. Its
   `lag_events` is 64 at handoff. That counts events after the cursor
   across all streams, including events that another part handles.
   The other parts have yet to read either page.
3. Start all parts again under the same names. After an empty poll,
   check `status` and retry while behind. The recovery timer includes
   explicit release when requested, any remaining lease wait, and the
   work until all parts catch up and release their leases. Replay and
   recovery both exclude the final checks of every book's version and
   page total, the sum of applied events and zero remaining lag.

Each stop mode runs in both layout orders on fresh databases. The writers
are idle during replay and recovery. Dropping a runner leaves its lease
in PostgreSQL. It does not simulate a crash during a write.

One local arm64 run on PostgreSQL 18.7 gave these medians and ranges in milliseconds.
Replay covers four samples per layout and each handoff covers two.

| Parts | Full replay | Release | Drop |
| ---: | ---: | ---: | ---: |
| 1 | 687 (588-802) | 63 (44-83) | 1,012 (986-1,037) |
| 2 | 457 (383-499) | 67 (60-73) | 1,023 (1,015-1,032) |
| 4 | 471 (358-598) | 50 (43-56) | 1,023 (1,018-1,027) |

Two parts reduced replay time here. Four read twice as many pages in
total as two and sometimes took longer. The benchmark uses a one-second
lease and a 20 ms poll interval. Part of the lease has already elapsed
when timing starts. More parts cannot shorten the stopped part's lease.
Measure with your own handler and workload before changing the layout.

## Snapshot

`make bench BENCH=snapshot` runs the [example store](../outlast/examples/snapshot/store.rs) on one connection. The Bench workflow runs it with `job=parts`. It appends 100, 10,000 and 100,000 events to separate streams. The snapshot leaves 50 events to replay in the first stream and 100 in the other two. Each event adds two pages.

After warming both paths it takes 21 samples per stream, alternating which read goes first. `replay` folds the full stream with `events::load`. `restore` includes the snapshot query, the check of the last saved event and the remaining events. Each read must agree on the stream, page count, version and last event id. `save` measures an upsert of the already computed prefix in its own transaction. It excludes computing that prefix. The benchmark prints p50, p95 and p99 in milliseconds. With 21 samples p99 is the slowest sample.

## Claim plan

`cargo run --release -p outlast-bench --bin claim` measures the claim of the outbox dispatcher on a connection whose plan was made while every message waited, as when all of them wait for a retry, and on one whose plan was made after they became available. It fills an outbox of 10,000, 100,000 and 1,000,000 messages that become available a few seconds later, analyzes it, prepares the claim and runs it six times on each connection, waits until the messages are available, then times 21 claims of 10 messages on each, each rolled back. It compares the claim before #59, which compared with `now()`, and after it, with `(SELECT now())`, under the default `plan_cache_mode` and under `force_generic_plan`.

Median time of a claim, PostgreSQL 18.7 on an Apple M-series laptop, 2026-12-19:

| Messages | `plan_cache_mode` | Planned while | `now()` | `(SELECT now())` |
| --- | --- | --- | --- | --- |
| 10,000 | `auto` | every message waited | 0.55 ms | 0.55 ms |
| 10,000 | `force_generic_plan` | every message waited | 7.97 ms, Seq Scan | 0.44 ms |
| 100,000 | `auto` | every message waited | 0.55 ms | 0.53 ms |
| 100,000 | `force_generic_plan` | every message waited | 93.6 ms, Seq Scan | 0.45 ms |
| 1,000,000 | `auto` | every message waited | 0.55 ms | 0.59 ms |
| 1,000,000 | `force_generic_plan` | every message waited | 1,024 ms, Seq Scan | 0.45 ms |
| any | either | messages available | 0.44 to 0.54 ms | 0.43 to 0.53 ms |

Under the default `auto` the plan of the claim reached the messages through the primary key before and after #59. A database or role that sets `plan_cache_mode = force_generic_plan`, which some teams set to avoid planning each statement, kept before #59 a plan made while every message waited that read the whole outbox for each claim, and the time grew with the outbox. After #59 every case uses the primary key.

## Batch appends at different delays

Run the `append-delay` job of Bench or use an x86-64 machine with Docker.

```sh
cargo test --release --locked --manifest-path outlast-bench/kurrent/Cargo.toml
cargo run --release --locked --manifest-path outlast-bench/kurrent/Cargo.toml -- delay
```

Eight workers each keep ten orders. Each worker warms every order once,
then makes 100 appends of one or ten order lines, rotating through its orders.
Each line has a SKU, quantity, price and line number. This is a synthetic
workload with no contention on an order. No production traffic was sampled.

| Path | Work per measured append |
| --- | --- |
| outlast | Begin, `events::append` at the expected version, commit. A batch also sends a savepoint and its release around the insert. |
| function | Begin, call [bench_append](kurrent/src/append.sql), commit. Its exception block rolls back the insert on a unique violation. |
| sql | Begin, insert at supplied versions into the same indexed table, commit. Skips the head read and relies on constraints to reject duplicates. |
| kurrentdb | One append with the expected revision using the published Rust client. |

A loopback TCP proxy queues response bytes for 0, 2 or 5 ms on both
protocols. Those are requested delays. Scheduling, transport and server
time add to them. The second pass reverses both delay and system order.
Every PostgreSQL path starts with an empty event table and uses the same
pool with checkout pings disabled. KurrentDB uses fresh streams on the
same server. The run checks returned revisions on KurrentDB and row counts
and line numbers against versions on PostgreSQL.

Read the rate as appends per second across workers. Latencies in ms run from
the start of the write after building the events through acknowledgement
or commit. Compare the two passes separately. The warmup and final checks
are outside the timings.

The function lives only in the disposable benchmark database. It handles
the expected-version success path and returns zero for conflicts. It does
not classify repeated IDs, implement retry policy or support every
`Expected` mode. The rollback test exercises a duplicate inside one batch,
a stale version and caller rollback. Production use would also need the
concurrent append suite and a deployment plan from [issue 56](https://github.com/chrysaor/outlast/issues/56).

The [x86-64 run](https://github.com/chrysaor/outlast/actions/runs/53291972014)
gave these p50 times in ms. Each pair is the forward and reverse pass.

| Events | Added delay | outlast | function | sql | kurrentdb |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 ms | 2.30 / 2.35 | 2.77 / 2.09 | 1.79 / 1.67 | 2.84 / 1.73 |
| 1 | 2 ms | 14.58 / 14.03 | 14.08 / 14.27 | 14.00 / 14.47 | 8.32 / 8.34 |
| 1 | 5 ms | 26.16 / 26.29 | 25.94 / 26.20 | 26.74 / 26.86 | 14.76 / 14.45 |
| 10 | 0 ms | 3.60 / 3.15 | 3.16 / 3.31 | 1.99 / 2.12 | 3.26 / 2.07 |
| 10 | 2 ms | 21.46 / 21.27 | 14.87 / 15.00 | 14.13 / 14.48 | 9.98 / 8.94 |
| 10 | 5 ms | 39.11 / 39.06 | 26.80 / 26.58 | 26.36 / 26.09 | 16.24 / 15.62 |

At 5 ms the function raised ten-event throughput from 186 to 282 and
from 177 to 278 appends/s. KurrentDB reached 391 and 432. The two saved
round trips matter for distant batches. One event already takes one
append statement. With no added delay even the batch p50 changed direction
between passes. Tail latency varied too. At 2 ms the batch p99 went from
44 to 65 ms in one pass and from 186 to 155 ms in the other.

Keep the default free of functions. Before offering an opt-in path, measure
a user's batch frequency, network latency and conflicts and check whether
the gain justifies a separate migration and a second implementation.

## KurrentDB

`outlast-bench/kurrent` compares the event store of outlast with [KurrentDB](https://www.kurrent.io/) (EventStoreDB), the best player for event stores. It is a crate of its own, outside the workspace, so that the gRPC client of KurrentDB and what it pulls in stay out of the dependencies of the workspace and of `cargo deny`:

```
cargo run --release --manifest-path outlast-bench/kurrent/Cargo.toml
```

It starts PostgreSQL and KurrentDB 26.2, pinned by digest, each in a container of its own with its defaults and KurrentDB without TLS, and runs the same work against both with the official client, `kurrentdb` 1.2.0. Eight workers append 2000 times each, every append to one of 50 streams of the worker with the version it expects:

| Part | outlast | KurrentDB |
| --- | --- | --- |
| append-1, append-10 | `events::append` of 1 or 10 events in a transaction of its own | `append_to_stream` of 1 or 10 events with `StreamState::StreamRevision` |
| append-1+row | The append and an insert of a business row in one PostgreSQL transaction | The append, then the insert in PostgreSQL on its own: a process that stops between them leaves one without the other |
| read_all | `events::read_all` through every event, 1000 at a time | `read_all` forwards from the last position, 1000 at a time, without system events, each payload parsed as JSON |

`ORDER`, `outlast,kurrentdb` by default, sets which system runs first in each part. The `kurrent` job of the Bench workflow runs it once in each order. The image of KurrentDB is built for x86-64 only, so the numbers come from that job: on an ARM machine KurrentDB runs under emulation.

The official Rust client builds its connector with `HttpConnector::new()` and does not set `TCP_NODELAY`, so a request that follows a pause waits for the delayed acknowledgement of the server, about 40 ms on Linux. The job therefore runs KurrentDB twice: `kurrentdb` with the client as published, what a team that adopts it from Rust gets, and `kurrentdb-nodelay` with the same client built with one line added, `http.set_nodelay(true)`, which is what the server can do. The job adds that line in a copy of the client and builds against it with `patch.crates-io`; the repository holds no copy.

Run [50286408351](https://github.com/chrysaor/outlast/actions/runs/50286408351) of the Bench workflow, on `ubuntu-latest` with 4 CPUs, on 2026-12-18, the range over the two orders of each pair:

| Part | outlast | kurrentdb | kurrentdb-nodelay |
| --- | --- | --- | --- |
| append-1 | 1,688-1,996/s, p50 3.4 ms | 2,380-2,970/s, p50 1.9-2.4 ms | 2,877-3,280/s, p50 1.9-2.3 ms |
| append-10 | 2,067-2,311/s, p50 2.9 ms | 2,400-2,609/s, p50 2.0-2.1 ms | 1,914-3,631/s, p50 1.8-1.9 ms |
| append-1+row | 1,387-1,984/s, p50 3.6-3.7 ms, one transaction | 213-280/s, p50 42 ms, two writes | 2,297-2,593/s, p50 2.2-2.3 ms, two writes |
| read_all | 260,332-271,040 events/s, p50 3.5-3.6 ms a page | 21,049-21,237 events/s, p50 46-47 ms a page | 101,681-117,570 events/s, p50 8.4-9.1 ms a page |

KurrentDB appends faster with a client that sets `TCP_NODELAY`: 1.4 to 1.9 times the rate of outlast for one event, 0.9 to 1.6 times for ten, at about 1 ms less at the p50 of each append. outlast reads `read_all` 2.2 to 2.7 times as fast as KurrentDB, and 12 times as fast as the published Rust client. With a business row, outlast writes the row and the events in one transaction; KurrentDB cannot, so a process that stops between its two writes leaves one without the other, and the application needs an outbox or a check of its own to repair it. outlast runs in the database the application already has; KurrentDB is a second server to run, back up and watch. The p99 of both moved between 13 and 58 ms from run to run on the shared runner, so only the rates and the p50 are compared here.

## Adoption

The job `adoption` of CI makes a new crate from the Install section and the Example of the README, with the outlast of the repository, and runs it against a new PostgreSQL. `ROUNDS=3 make verify STEPS=adoption` does the same here. It builds the crate with and without outlast, each from nothing with the crates downloaded, in turns, and prints the median. With three rounds or more it fails when the fastest build with outlast takes more than 1.3 times the fastest without it, and at any number of rounds when the first message comes later than 2 s after the start of the program. Compare only builds of one run: over three runs of the job with one build of each, the build with outlast took 15.2 to 21.0 s, on different runners.

| Code | Date | Build with sqlx and tokio | With outlast too | outlast adds | To the first message, that build included |
| --- | --- | --- | --- | --- | --- |
| 0.7.1 | 2026-12-23 | 14.6 s (14.6 to 14.7) | 17.2 s (17.0 to 17.2) | 2.6 s | 17.3 s |

### Beside pgmq

The time from `cargo add` to a first message, measured by hand on 2026-12-17 with outlast 0.6.0 and the pgmq crate 0.33.7, each in a new crate against `postgres:18.7-alpine3.24`. The task: change a row of business data and publish a message in one transaction, then receive the message and print it. Each first build took 13 to 15 s.

| | outlast | pgmq |
| --- | --- | --- |
| Dependencies to add | `outlast`, `sqlx`, `tokio` | `pgmq` with `install-sql-embedded`, `sqlx`, `tokio`, `serde_json` |
| With the latest `sqlx`, 0.9 | Builds | Nine errors: the crate needs `sqlx` 0.8, which its README does not say |
| Code to write | None: the Example of the README runs as it is | 42 lines: a call that installs the SQL of pgmq, `send_with_cxn` in the transaction, and a loop that reads, sleeps when the queue is empty and deletes |
| What the receiving side does | `Dispatcher` retries with backoff, holds a lease, keeps the order of each key and sends several keys at once | What the loop above does: no order of a key, no backoff |

The two take about the same time to a first message. outlast gives more for it, and builds with the `sqlx` of today.

## Results

The numbers in the Performance section of the [README](../README.md) come from these runs of the Bench workflow, on `ubuntu-latest` with 4 CPUs and the image of `outlast-testkit`, PostgreSQL 18.7, on 2026-12-15 and, for the first, 2026-12-23:

| Run | Inputs | Numbers |
| --- | --- | --- |
| [51365690120](https://github.com/chrysaor/outlast/actions/runs/51365690120) | `compare`, loads `trickle` and `burst`, 10 rounds, in turns with the change of pull request #88 | Median publishes a second and p99 of outlast-poll-100 and outlast-notify, the lines that begin with `old`: the code of 0.7.1. outlast-notify polls every 500 ms |
| [49607833701](https://github.com/chrysaor/outlast/actions/runs/49607833701) | `deadlines`, load `backlog`, 3 rounds | Median p99 of outlast-2 and pgmq |
| [49602656653](https://github.com/chrysaor/outlast/actions/runs/49602656653) | `deadlines`, load `wave`, `analyze`, 3 rounds | Median p99 of outlast-2c4b16, pgmq-c4, outlast-2b16 and pgmq |
