# Events

An append-only event store in PostgreSQL. You append events to a stream in your own transaction, at the version you expect the stream to be at, and you read every event of every stream in one order that never skips one.

It is a store and nothing more. It has no command bus, no handler registry and no aggregate trait. You read a stream, fold it into your state with a function, decide, and append.

## What it guarantees

- `append` writes the events on the connection you pass, so they commit and roll back with the rest of your transaction.
- Of two transactions that append to one stream at the same expected version, one commits its events and the other gets `AppendError::Conflict`. The second waits for the first, and is written when the first rolls back.
- An append writes all of its events or none of them. `AppendError::Conflict` and `AppendError::EventIdReused` write nothing and leave your transaction usable, so you can still commit your other writes. A conflict is not a failed statement. This holds when another transaction takes one of the event ids of a batch while the append runs, when the future of `append` is dropped between two statements, and outside a transaction: the events of a batch go in with one statement that fails on a conflict, under a savepoint of the append that it rolls back to before it reads again.
- The store keeps one event for each event id. The same events appended to their stream again answer `Appended::Repeated` and are stored once.
- `read_stream` returns the events of a stream in the order of their versions, 1, 2, 3 and so on without a gap.
- `read_all` returns the events of every stream in one order that never changes. A reader that stores the position of the last event it handled and reads on from it sees every committed event once. The events of one stream come in the order of their versions.
- outlast never changes and never deletes an event.

## What it does not guarantee

- After `AppendError::Database`, or when the future of `append` is dropped before it finishes, your transaction may be aborted, and a commit of an aborted transaction rolls back your other writes without an error. Roll it back. The next statement on that connection can answer the error of the statement that was dropped, such as a unique violation.
- In a `REPEATABLE READ` or `SERIALIZABLE` transaction an append of several events that another transaction took the place of answers `AppendError::Database`, not `AppendError::Conflict`, because its read does not see the other transaction: the unique violation, or a serialization failure when the other transaction is serializable too. The append rolls back to its savepoint on any failure of the insert of a batch, so your transaction stays usable. An append of one event there answers a serialization failure, and your transaction is aborted. Retry in a new transaction, as the PostgreSQL manual says of both errors in [Serialization Failure Handling](https://www.postgresql.org/docs/current/mvcc-serialization-failure-handling.html).
- The order of `read_all` is the order in which the transactions began, not the order in which they committed, and it is not the order of `recorded_at`. An event of a transaction that began before the one that wrote the event before it in its stream comes right after that event. Use it to follow the log, not to tell which of two streams changed first.
- `read_all` returns only the events of transactions that began before every transaction that is still open in the database server. A transaction that stays open, in any database of that server, holds every reader back until it ends. Keep transactions short, and set `idle_in_transaction_session_timeout`.
- `load` reads from the first event. The application can [restore from a snapshot](#restore-from-a-snapshot) with `read_stream`.
- An append of one event takes one statement, which reads the stream and inserts the event. An append of several events in a transaction also takes a savepoint and its release, three statements when nothing gets in its way, four more for each time it inserts again and one more when it then answers an error, and a subtransaction with a transaction id of its own. PostgreSQL can slow the snapshots of every session while a transaction has had more than 64 subtransactions that wrote ([Subtransactions](https://www.postgresql.org/docs/current/subxacts.html)). A savepoint the append released still counts, so keep the appends of several events in one transaction, together with your own savepoints, below that. Each conflict of a batch leaves a unique violation in the log of the server.
- Outside a transaction that sqlx began, with `begin` or `begin_with`, an append of several events first asks the server whether a transaction block is open, one more statement. A transaction begun with a `BEGIN` statement of your own then gets the savepoint like any other, and without a transaction the append takes no savepoint and two statements, because its one insert is all or nothing on its own.
- It does not hand events to consumers, and it keeps no position for a reader. You call `read_all` and store the position.
- It does not change the format of a stored event. A payload you wrote is the payload you read, so your code must read every format it ever wrote.

## Use it

Apply the `sql` of each entry of `MIGRATIONS` once, in order, with your migration tool. [`crate::migrations`] holds the `MIGRATIONS` of every module that the features turn on, in the order they apply. The table `outlast_event` is created in the first schema of the connection's `search_path`. It needs PostgreSQL 15 or newer.

```rust,no_run
use outlast::events::{AppendError, Expected, NewEvent, Stream, append, load};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[derive(Serialize, Deserialize)]
struct Borrowed {
    reader: String,
}

async fn borrow(pool: &PgPool, book: &str, reader: &str) -> Result<bool, AppendError> {
    let stream = Stream::new("book", book);
    loop {
        let mut tx = pool.begin().await?;
        let (on_loan, version) = load(&mut tx, &stream, false, |_, event| {
            event.event_type == "borrowed"
        })
        .await?;
        if on_loan {
            return Ok(false);
        }
        let event = NewEvent::new("borrowed", &Borrowed { reader: reader.to_owned() })
            .expect("the event is JSON");
        match append(&mut tx, &stream, Expected::Version(version), &[event]).await {
            Ok(_) => {
                tx.commit().await?;
                return Ok(true);
            }
            Err(error) if error.should_retry() => continue,
            Err(error) => return Err(error),
        }
    }
}
```

To follow every event, keep the position of the last one you handled:

```rust,no_run
use outlast::events::{Position, read_all};
use sqlx::PgPool;

async fn follow(pool: &PgPool, mut after: Position) -> Result<Position, sqlx::Error> {
    for event in read_all(pool, after, 100).await? {
        println!("{} {} {}", event.stream.kind, event.stream.id, event.event_type);
        after = event.position;
    }
    Ok(after)
}
```

`Position::parts` gives the two numbers of a position to store, and `Position::from_parts` makes the position from them. Store them in the database of the events: a position kept elsewhere can pass new events after a failover that lost commits, see [LIMITS.md](https://github.com/chrysaor/outlast/blob/main/outlast/LIMITS.md#failover-and-replicas).

## Restore from a snapshot

For a long stream that you read often, save the state you have already computed. Run `cargo run --example snapshot` from a checkout. The [example](https://github.com/chrysaor/outlast/blob/main/outlast/examples/snapshot.rs) counts pages read. Its [store](https://github.com/chrysaor/outlast/blob/main/outlast/examples/snapshot/store.rs) uses an application table in the same database. No outlast migration creates it.

1. Save the state, stream kind and id, state format, version and last event id. If the state includes uncommitted events, save it in their transaction so a rollback removes both. A late save cannot replace a newer version of that format.
2. Read the saved format you understand. Start `read_stream` at `version - 1` so the first row should be the last event the snapshot includes. Check both its version and its id. If the snapshot is missing, ahead of the stream or points at a different event, start over with `load`.
3. Skip that first row and apply the rest in order. Page from the last applied version. Append decisions with `Expected::Version` of the restored state. If another writer wins, reload and decide again.

Keep the event history. The check cannot detect a wrong page count or a rewritten history that reuses the same event id. Only save state derived from that stream. Change the format when the fold changes. Discard incompatible snapshots when restoring a database. A snapshot ahead of the stream keeps forcing full replay until you remove it or the stream catches up. Database and decoding errors still reach the caller.

Measure the cost of both saving and reading with `make bench BENCH=snapshot`. For short streams a snapshot can cost more than replay.

## The table

You can read `outlast_event`: the names and the types of these columns do not change, and a later release can add more. Only the API writes rows.

| Column | Type | Meaning |
| --- | --- | --- |
| `position` | `bigint` | A number that grows with every event. Second part of the order of `read_all`. |
| `transaction_id` | `bigint` | The number of the transaction that appended the event, or the number of the event before it in its stream when that is higher. First part of the order of `read_all`. |
| `stream_kind`, `stream_id` | `text` | The stream of the event. |
| `version` | `bigint` | The place of the event in its stream, from 1. |
| `event_id` | `uuid` | The identity of the event, unique in the table. |
| `event_type` | `text` | The name of what happened. |
| `payload` | `jsonb` | What happened. |
| `metadata` | `jsonb` | What is known about the event and is not part of it. |
| `recorded_at` | `timestamptz` | When the transaction that appended the event began, by the database clock. |

A logical copy of the table into another server, such as a dump and restore, keeps the values of `transaction_id` while the new server counts its transactions from the start. Before you append there, make sure its transaction counter is above the highest `transaction_id` of the table, or the new events come before the old ones in `read_all`.
