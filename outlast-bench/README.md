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
| outlast-notify | Polling every 500 ms, with `outbox::wake_on_notify` and `outbox::Notifier::notify` after each commit |
| pgmq | [pgmq](https://github.com/pgmq/pgmq) 1.13.2 installed from its SQL file in `competitors/pgmq`: `pgmq.send` in the transaction, two consumers that call `pgmq.read_with_poll` for 16 messages with its default 100 ms poll, then one `pgmq.delete` for what they read |

The load idle publishes nothing for 10 s and reports the commits, WAL and flushes of each second: what waiting costs. `SYSTEMS`, a comma-separated list of the names above, runs some systems only.

`commits/msg` is the count of transactions the server committed during a run, `xact_commit` of `pg_stat_database`, divided by the messages: it counts the publishing transactions, the claims, the deletes and the polls that found nothing. `wal B/msg` is the WAL the server wrote, `wal_bytes` of `pg_stat_wal`, and `fsyncs/msg` the flushes of WAL to disk, `fsyncs` of `pg_stat_io`, each divided by the messages: a commit that wrote nothing flushes nothing, so these say what the commits cost the disk. pgmq does not keep the order of a key; outlast does, and pays for it in its claim.

`cargo run --release -p outlast-bench --bin deadlines` compares the deadlines of outlast with pgmq messages sent with a delay. Each scheduling transaction inserts a row of business data, and each handler updates it: outlast in the transaction that ends the deadline, pgmq in one transaction with `pgmq.delete` for each batch it read.

| Load | What it does |
| --- | --- |
| spread | One producer schedules 300 deadlines, one every 20 ms, each due 1 s later |
| backlog | As spread, over 500,000 deadlines or messages already waiting, due in an hour and analyzed before the run |
| wave | Eight producers schedule 1500 deadlines each, all due at the same moment 10 s after the start |

| System | What it does |
| --- | --- |
| outlast-2-1s | Two processes, one `DeadlineWorker` each, polling every second, the old default |
| outlast-2 | Two processes, one `DeadlineWorker` each, with the default `WorkerConfig` |
| outlast-2x16 | Two processes, 16 workers each on one pool: as many deadlines at once as pgmq |
| outlast-2c16 | Two processes, one `DeadlineWorker` each, with `concurrency` 16 |
| outlast-2b16 | Two processes, one `DeadlineWorker` each, with `batch` 16: 32 deadlines at once in two transactions, as pgmq |
| outlast-2c4b16 | Two processes, one `DeadlineWorker` each, with `concurrency` 4 and `batch` 16: 128 deadlines at once in eight transactions, as pgmq-c4 |
| pgmq | Two consumers of 16 at a time, as in `compare` |
| pgmq-c4 | Eight consumers of 16 at a time, four in each process |

`late` is the time from the due time to the end of the handler's write, before the deadline is deleted and its transaction commits, for every system. Both times are read from the clock of the database: the due time from `now()` where the deadline is scheduled, and the end of the write from `clock_timestamp()` in the statement that writes. The clock of the benchmark process takes no part, so a gap between it and the database does not move the numbers.

River ran in an earlier version of this harness (pull request #25 and the one that removed it). It was behind pgmq in every measure of both binaries, and behind or level with outlast at the same concurrency, so it is no longer run: the harness keeps the players that outlast has yet to beat.

`SYSTEMS` takes a comma separated list of the names above and runs only those. With `STATEMENTS` set, each run of `deadlines`, and of `compare` from its start, starts its server with `pg_stat_statements`, tracking nested statements too, and prints the statements that took the most time on the server after it, with their calls, time, rows and buffers: for the wave it counts from the moment the producers finish, so it shows what draining the wave costs. The time is the server's alone, planning included; the round trips and the commits wait on the disk are not in it. With `ANALYZE` set, each run analyzes every table once the producers finish, as autovacuum would on a server that runs for longer than a run does. Without it the planner of outlast's claim has no statistics of the deadlines it filters by kind, guesses that few of them match, and sorts every due deadline at each claim in place of reading the first ones of the index; pgmq keeps one table for each queue and filters nothing out, so it does not meet this.

The [Bench workflow](../.github/workflows/bench.yml) runs it on a GitHub runner by hand, so that numbers come from a machine with nothing else on it. Compare numbers only within one run.

## Adoption

The time from `cargo add` to a first message, measured by hand on 2026-12-17 with outlast 0.6.0 and the pgmq crate 0.33.7, each in a new crate against `postgres:18.7-alpine3.24`. The task: change a row of business data and publish a message in one transaction, then receive the message and print it. Each first build took 13 to 15 s.

| | outlast | pgmq |
| --- | --- | --- |
| Dependencies to add | `outlast`, `sqlx`, `tokio` | `pgmq` with `install-sql-embedded`, `sqlx`, `tokio`, `serde_json` |
| With the latest `sqlx`, 0.9 | Builds | Nine errors: the crate needs `sqlx` 0.8, which its README does not say |
| Code to write | None: the Example of the README runs as it is | 42 lines: a call that installs the SQL of pgmq, `send_with_cxn` in the transaction, and a loop that reads, sleeps when the queue is empty and deletes |
| What the receiving side does | `Dispatcher` retries with backoff, holds a lease, keeps the order of each key and sends several keys at once | What the loop above does: no order of a key, no backoff |

The two take about the same time to a first message. outlast gives more for it, and builds with the `sqlx` of today.

## Results

The numbers in the Performance section of the [README](../README.md) come from these runs of the Bench workflow, on `ubuntu-latest` with 4 CPUs and the image of `outlast-testkit`, PostgreSQL 18.7, on 2026-12-15:

| Run | Inputs | Numbers |
| --- | --- | --- |
| [49610552805](https://github.com/chrysaor/outlast/actions/runs/49610552805) | `compare`, load `burst`, 1 round | Publishes a second and p99 of outlast-poll-100, outlast-notify and pgmq |
| [49610571899](https://github.com/chrysaor/outlast/actions/runs/49610571899) | `compare`, load `trickle`, 1 round | p99 of outlast-notify and pgmq |
| [49607833701](https://github.com/chrysaor/outlast/actions/runs/49607833701) | `deadlines`, load `backlog`, 3 rounds | Median p99 of outlast-2 and pgmq |
| [49602656653](https://github.com/chrysaor/outlast/actions/runs/49602656653) | `deadlines`, load `wave`, `analyze`, 3 rounds | Median p99 of outlast-2c4b16, pgmq-c4, outlast-2b16 and pgmq |
