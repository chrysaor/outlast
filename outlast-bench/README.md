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

`cargo run --release -p outlast-bench --bin compare` runs the same loads against the best players that sit on PostgreSQL alone, each on a fresh server of the same image, with two workers of 16 at a time and a row of business data written in each publishing transaction:

| System | What it does |
| --- | --- |
| outlast-poll-500 | Two dispatchers with the default `DispatcherConfig` but polling every 500 ms, the old default |
| outlast-poll-100, outlast-poll-50 | The same, polling every 100 ms (the default) or 50 ms |
| outlast-notify | Polling every 500 ms, with `outbox::wake_on_notify` and `outbox::Notifier::notify` after each commit |
| pgmq | [pgmq](https://github.com/pgmq/pgmq) 1.13.2 installed from its SQL file in `competitors/pgmq`: `pgmq.send` in the transaction, two consumers that call `pgmq.read_with_poll` for 16 messages with its default 100 ms poll, then one `pgmq.delete` for what they read |
| river-16, river-100 | [River](https://github.com/riverqueue/river) 0.51.2, the Go program in `competitors/river`: `InsertTx` in the transaction, two clients with `MaxWorkers` 16, or 100 as in the River documentation, and the other defaults. It needs Go and `DATABASE_SERVER`, a URL without a database name; each run creates its own database |

The load idle publishes nothing for 10 s and reports the commits, WAL and flushes of each second: what waiting costs. `SYSTEMS`, a comma-separated list of the names above, runs some systems only.

`commits/msg` is the count of transactions the server committed during a run, `xact_commit` of `pg_stat_database`, divided by the messages: it counts the publishing transactions, the claims, the deletes and the polls that found nothing. `wal B/msg` is the WAL the server wrote, `wal_bytes` of `pg_stat_wal`, and `fsyncs/msg` the flushes of WAL to disk, `fsyncs` of `pg_stat_io`, each divided by the messages: a commit that wrote nothing flushes nothing, so these say what the commits cost the disk. Neither pgmq nor River keeps the order of a key; outlast does, and pays for it in its claim.

The [Bench workflow](../.github/workflows/bench.yml) runs it on a GitHub runner by hand, so that numbers come from a machine with nothing else on it. Compare numbers only within one run.
