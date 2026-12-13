The outbox of [`crate::outbox`] for an application whose data is in one SQLite database. Turn on the feature `sqlite`. It is new and covers the outbox only: the inbox, deadlines, sagas and events are on PostgreSQL alone.

## What it guarantees

- A message that `publish` stores exists when your transaction commits and never exists when it rolls back.
- Each message is sent at least once. A dispatcher deletes a message only after the transport returns `Ok`.
- Messages of one key are sent in the order of the commits that published them. SQLite runs one writing transaction at a time, so no lock is taken.
- At most one message per key is in flight, and a message that fails holds back the later messages of its key. It is retried after a delay that starts at `Backoff::first` and doubles up to `Backoff::max`.
- A dispatcher holds a message for `DispatcherConfig::lease`. Another dispatcher of the same database takes it over after that, and the first one's result is rejected: `Outcome::Fenced`.
- A dispatcher takes only the kinds that its transport names.

## How it differs from the PostgreSQL outbox

- One process. SQLite over a network file system is not safe, so the dispatchers and the publishers share one machine and, in practice, one process.
- `run` sends as many messages at once as `DispatcherConfig::concurrency` says, each of another key, and deletes them, stores retries and takes the next ones in one transaction, as on PostgreSQL.
- `Dispatcher::wake` wakes a dispatcher of this process at once. Since publishers and dispatchers share the process, call it after each commit: on a laptop the p99 from publish to send fell from about 500 ms to under 2 ms.
- Times come from `unixepoch('subsec')` when each statement runs, not when the transaction began.
- SQLite does not queue writers fairly. With many connections that write, a writer waits in the busy handler, which sleeps and tries again, and a dispatcher can wait seconds behind publishers. Open the pool that writes with one connection, so that the pool queues writers in order, as below.
- No `waiting`, `late`, `cancel` or fail points yet.

## Use it

```rust,no_run
use std::str::FromStr;

use outlast::sqlite::outbox::{self, Dispatcher, DispatcherConfig};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};
# struct Stdout;
# impl outbox::Transport for Stdout {
#     fn kinds(&self) -> Vec<String> { vec!["wallet-charged".to_owned()] }
#     async fn send(&self, _: &outbox::Message) -> Result<(), outlast::outbox::BoxError> { Ok(()) }
# }

async fn start() -> Result<(), sqlx::Error> {
    let options = SqliteConnectOptions::from_str("sqlite://app.db")?
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal);
    let pool = SqlitePoolOptions::new().max_connections(1).connect_with(options).await?;
    for sql in outbox::MIGRATIONS {
        sqlx::raw_sql(*sql).execute(&pool).await?;
    }

    let mut tx = pool.begin().await?;
    sqlx::query("UPDATE wallet SET balance = balance + 1 WHERE id = 'w-1'").execute(&mut *tx).await?;
    outbox::publish(&mut *tx, "w-1", "wallet-charged", &1).await?;
    tx.commit().await?;

    let dispatcher = Dispatcher::new(pool, Stdout, DispatcherConfig::default());
    dispatcher.run(std::future::pending()).await;
    Ok(())
}
```
