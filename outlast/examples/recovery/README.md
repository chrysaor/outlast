# Recover stalled work

Run the [drill](../recovery.rs) from the repository root with Docker running.

```sh
cargo run --release --locked --example recovery
```

It starts a disposable PostgreSQL server. Each round fails the first of
two sends on one key, exhausts one deadline and stops the orders projection
on one event. The failed runner releases its lease. The replacement workers
have healthy handlers. No broker or external service is contacted.

## Decide what needs a retry

Read the five queries below in one short, read-only transaction at
`REPEATABLE READ`. Close it before investigating or acting. A snapshot
can go stale. Keep payloads, keys and stored errors out of routine logs.

| Symptom | What to check | After fixing the cause |
| --- | --- | --- |
| Messages wait | Check `outbox::waiting` and sample `outbox::late`. In this drill the first has an error and its successor has no attempts. | Resume the dispatcher. Let it retry the original message. Republishing can duplicate delivery. Check both message IDs in order and verify that the queue drains. |
| A deadline exhausted its attempts | Check `deadline::overdue().failed` separately from the age of runnable work. Inspect `deadline::failed` and approve a specific ID only after checking the business effect. | Call `deadline::run_again` in your transaction. If it returns false, stop and read again. Commit and check for completion by the worker. A falling failed count alone only shows that the row left the failed set. |
| A projection stopped | Read `projection::status` for its name. Check `failed_event`, `held` and `lag_events`. A missing status means no cursor was found. | Let the runner retry or start its replacement under the same name after release or lease expiry. Check that the cursor advances, the failure clears and lag falls. The cumulative failure count stays. |

The drill rejects unexpected counts before acting. In production the lists
are bounded and other workers can move between reads. Track the selected
work and verify the application effect even if new arrivals keep queues busy.

## What these queries leave open

- A late message has no next retry time or current lease in the result.
  Check dispatcher activity and backoff before diagnosing a dead worker.
- A failed deadline has no failure generation. If another operator retries
  it and it fails again, the same ID can be eligible again. Coordinate
  retries and reconcile an unknown commit outcome before repeating a request.
- A held projection gives no worker identity. Use service telemetry to
  locate its owner. A lease alone does not show progress.

## Read the timings

The program reports nearest-rank p50, p95 and p99 in microseconds for 100
sequential rounds on one database. Each total covers diagnosis, retry and
worker calls, and final reads. The timer excludes startup, failure injection,
human decisions and repair. Immediate retries, one deadline attempt and
explicit worker calls remove backoff and polling waits. These results measure
the mechanics on this machine. They do not predict incident duration.
