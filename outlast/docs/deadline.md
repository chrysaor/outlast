# Deadlines

Deadlines stored in PostgreSQL. You schedule and cancel a deadline in your own transaction. Workers in any number of processes run each due deadline through your handler.

## What it guarantees

- A deadline that `schedule` stores exists when your transaction commits and never exists when it rolls back. `cancel` follows your transaction the same way.
- The database decides when a deadline is due. `schedule` stores `now() + after`, and workers compare it with the `now()` of the database, never with their own clock.
- One worker at a time holds a deadline. A worker takes it with `FOR UPDATE SKIP LOCKED` and holds it for `WorkerConfig::lease`.
- The handler runs in a transaction that also deletes the deadline, so its database writes and the end of the deadline commit together.
- When a worker dies or stalls past its lease, another worker takes the deadline over. If the first worker finishes later, its delete does not match the new lease token, and its transaction rolls back. `run_once` returns `Outcome::Fenced`.
- A deadline cancelled while its handler runs does not complete. The handler's transaction rolls back.
- A handler that returns an error is retried after a delay that starts at `Backoff::first` and doubles up to `Backoff::max`. The table counts the attempts, so the count holds across restarts. A worker that dies during an attempt uses that attempt.
- After `WorkerConfig::max_attempts`, the deadline is marked failed and does not run again by itself. `failed` lists it with its last error.
- `run_again` makes a failed deadline due at once with all its attempts, in your transaction, and returns whether the deadline was failed, so of two calls only the first changes it. The deadline keeps its last error and the time it was first due.
- `overdue` counts the failed deadlines and measures how long ago the oldest deadline that can still run was first due, by the clock of the database. A retry does not make a deadline younger, so the age shows a deadline that keeps failing.
- `late` lists the deadlines that were first due longer ago than an age and the failed ones of any age, the one due first at the head and no more than a limit, each with its attempts, its last error, the time since it was first due and whether it is failed.
- A worker takes only the kinds that its handler names. During a rolling deployment, an old worker leaves a deadline of a new kind for a new worker.
- A handler that meets data it cannot read, such as data that a newer version wrote, returns `Leave`. The worker rolls the handler back, gives the attempt back, and makes the deadline due again after `Backoff::first`, so a rolling deployment does not use up its attempts. `run_once` returns `Outcome::Left`.

## What it does not guarantee

- Calls outside the database can happen more than once. A handler runs again after a crash or after its lease ends, and with `WorkerConfig::batch` above 1 also when another deadline of its batch fails, so make calls to other services idempotent.
- The lease is not extended while a handler runs unless you set `WorkerConfig::extend_up_to`. Without it a handler must finish within `WorkerConfig::lease`, and a batch with the deadlines it runs alone after a failure must too. With it a short lease and a slow handler fit together: the worker extends the lease while it works, and a deadline whose worker died is taken over after one lease.
- A deadline runs at its due time or later. When nothing is due, `DeadlineWorker::run` sleeps until the due time of the next deadline it saw, and never longer than `WorkerConfig::poll_interval`. The statement that takes due deadlines reads that due time too, with the same `now()`, looking no further ahead than `poll_interval`, so a poll costs no more with many deadlines far in the future. A deadline the worker did not see as the next one waits for its next look, at most `poll_interval`: one committed after it looked, one that another worker retried, left or ran again sooner, one that another transaction held locked when it looked, one whose lease ended, and every deadline after a step that failed or panicked.
- Every worker that saw the same next due time wakes at it, and all but the one that takes the deadline find nothing. With many workers and a sparse stream of deadlines, each deadline costs about one empty statement for each worker.
- `DeadlineWorker::run` takes up to `WorkerConfig::concurrency` due deadlines in one statement and runs them at the same time, with `WorkerConfig::batch` at 1 each in a transaction of its own on a connection of its own. One that fails, leaves or is fenced does not touch the others. It takes the next ones when all of them are done, so a slow handler holds back the rest of its batch. `run_once` takes one.
- With `WorkerConfig::batch` above 1, `run` takes `concurrency` times `batch` deadlines in one statement and hands each group of up to `batch` to `DeadlineHandler::handle_many`, in one transaction that removes the whole group when it commits. A handler can then do the work of many deadlines in one statement. When `handle_many` returns an error or panics, or a deadline of the group was cancelled or taken over, or stays locked by another transaction for about 60 ms after the group ended, the worker rolls the whole transaction back. Each deadline of the group that it still holds then runs alone with `handle`, one after another on the same connection, so that each commits, retries, fails or leaves on its own; a deadline it no longer holds answers `Outcome::Fenced` and does not run again. The work of a deadline that succeeds alone runs twice, once rolled back, and its calls outside the database happen twice. The delete of a batch skips rows that another transaction holds and tries them again a few times within about 60 ms, so a batch rides out the moment another worker's claim locks its rows, and a caller that cancels deadlines of a running batch never deadlocks with it. Without an override `handle_many` calls `handle` for each deadline in turn, in the one transaction, where they share `now()`, `SET LOCAL` settings and locks.
- Deadlines run oldest due first, with no other order between them.
- A kind that begins with `durably-saga:` belongs to a saga. outlast does not refuse it from you: a deadline you schedule with it goes to the worker of that saga, so give no kind of yours such a name.
- Failed deadlines stay in the table until you run them again with `run_again` or delete them with `cancel`. outlast never does either by itself.
- A handler must not `cancel` the deadline it runs, nor with `WorkerConfig::batch` above 1 another deadline of its batch. The worker then finds the deadline gone, treats the run as cancelled by someone else, and rolls it back.

## Use it

Apply the `sql` of each entry of `MIGRATIONS` once, in order, with your migration tool. [`crate::migrations`] holds the `MIGRATIONS` of every module that the features turn on, in the order they apply. The table `outlast_deadline` is created in the first schema of the connection's `search_path`.

```rust,no_run
use std::future::Future;
use std::time::Duration;

use outlast::deadline::{self, BoxError, Deadline, DeadlineHandler, DeadlineWorker, WorkerConfig};
use sqlx::{PgConnection, PgPool};

struct ExpireTopUp;

impl DeadlineHandler for ExpireTopUp {
    fn kinds(&self) -> Vec<String> {
        vec!["expire-top-up".to_owned()]
    }

    async fn handle(&self, conn: &mut PgConnection, deadline: &Deadline) -> Result<(), BoxError> {
        let top_up: i64 = deadline.payload()?;
        sqlx::query("UPDATE top_up SET status = 'expired' WHERE id = $1 AND status = 'pending'")
            .bind(top_up)
            .execute(conn)
            .await?;
        Ok(())
    }
}

async fn start_top_up(pool: &PgPool, top_up: i64) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("INSERT INTO top_up (id, status) VALUES ($1, 'pending')")
        .bind(top_up)
        .execute(&mut *tx)
        .await?;
    deadline::schedule(&mut *tx, "expire-top-up", &top_up, Duration::from_secs(60)).await?;
    tx.commit().await
}

async fn run_worker(pool: PgPool, shutdown: impl Future<Output = ()>) {
    let worker = DeadlineWorker::new(pool, ExpireTopUp, WorkerConfig::default());
    worker.run(shutdown).await;
}
```

`run_once` takes and runs at most one deadline and returns its `Outcome`. Use it in tests to drive a worker one step at a time.

`run` outlives a panic. A handler that panics is rolled back and retried like one that returned an error, with `panicked: ` and the message of the panic as its error, and the attempt counts toward `max_attempts`. The worker goes on with the next deadline. `DeadlineWorker::panics` returns the count of the panics it outlived: take it before the worker moves into its task, and serve it as a metric. `run_once` catches nothing, so a panic there unwinds into the caller and the deadline waits for its lease.

## Wake a sleeping worker

This API was added after 1.0.0-rc.2. With rc.2, the worker checks for earlier deadlines by polling.

A worker already wakes at the next due time it has seen. When a transaction commits a deadline due sooner, tell the worker to check again. Take `let wake = worker.wake();` before starting `worker.run(...)` in this process and call `wake.wake()` after commit. A wake never interrupts a handler or makes a future deadline due.

Across processes, run [`wake_on_notify`] beside the worker and share one [`Notifier`] among producers. The listener needs a connection of its own for `LISTEN`. Leave connections for the worker and the notifier. Use a shutdown signal for each task.

```rust,no_run
use outlast::deadline::{self, DeadlineHandler, DeadlineWorker, Notifier};
use sqlx::PgPool;
use std::time::Duration;

async fn listen<H: DeadlineHandler>(
    pool: PgPool,
    worker: &DeadlineWorker<H>,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<(), sqlx::Error> {
    deadline::wake_on_notify(&pool, worker.wake(), shutdown).await
}

async fn remind(pool: &PgPool, notifier: &Notifier, id: i64) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    deadline::schedule(&mut *tx, "reminder", &id, Duration::ZERO).await?;
    tx.commit().await?;
    notifier.notify();
    Ok(())
}
```

Construct `Notifier::new(pool.clone())` inside Tokio. It sends an empty notification on `outlast_deadline` in the background. Pending requests coalesce. A failed send, a disconnected listener or a process that stops between commit and notify can lose a wake. Polling continues. A longer `poll_interval` reduces idle queries and can delay work after a missed wake. Scheduling, retrying and moving a saga do not notify on their own. Notify after the surrounding transaction commits when an earlier deadline matters.

## The table

You can read `outlast_deadline`: the names and the types of these columns do not change, and a later release can add more. Only the API writes rows.

| Column | Type | Meaning |
| --- | --- | --- |
| `id` | `uuid` | The `DeadlineId`. |
| `kind` | `text` | What `schedule` received. |
| `payload` | `jsonb` | What `schedule` received. |
| `due_at` | `timestamptz` | When the next attempt may start, by the database clock. |
| `first_due_at` | `timestamptz` | The time `schedule` set, which a retry does not move. `NULL` in a row written before the column existed, which then counts from `due_at`. |
| `attempts` | `integer` | The attempts started so far. |
| `lease_token` | `uuid` | The claim of the worker that holds the deadline. Another claim writes another token. |
| `lease_until` | `timestamptz` | Until when that claim holds it, by the database clock. |
| `last_error` | `text` | The error of the last failed attempt. |
| `failed_at` | `timestamptz` | When the deadline used its last attempt. `NULL` while it can still run. |
