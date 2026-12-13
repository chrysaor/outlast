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

`cargo run --release -p outlast-bench --bin sqlite` runs the same loads on the SQLite outbox of the feature `sqlite`, in temporary files, with polling alone and with `Dispatcher::wake` after each commit. It needs no Docker.

The [Bench workflow](../.github/workflows/bench.yml) runs it on a GitHub runner by hand, so that numbers come from a machine with nothing else on it. Compare numbers only within one run.
