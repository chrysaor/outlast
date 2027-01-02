<h1 align="center">
  <img src="https://raw.githubusercontent.com/chrysaor/outlast/main/assets/sprout.png" alt="A green frog with a sprout" width="120"><br>
  <img src="https://raw.githubusercontent.com/chrysaor/outlast/main/assets/logo.svg" alt="outlast" width="220">
</h1>

<p align="center">
<a href="https://crates.io/crates/outlast"><img src="https://img.shields.io/crates/v/outlast?color=087f5b" alt="crates.io"></a>
<a href="https://docs.rs/outlast"><img src="https://img.shields.io/docsrs/outlast?color=087f5b" alt="docs.rs"></a>
<a href="https://github.com/chrysaor/outlast/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/chrysaor/outlast/ci.yml?branch=main&label=CI" alt="CI"></a>
<img src="https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-868e96" alt="MIT OR Apache-2.0">
</p>

<p align="center">
  <strong>Durable work for Rust services on PostgreSQL</strong><br>
  <a href="#install">Install</a> &middot;
  <a href="#example">First message</a> &middot;
  <a href="#run-the-examples">Examples</a> &middot;
  <a href="#what-it-guarantees-and-what-it-does-not">Guarantees</a> &middot;
  <a href="https://github.com/chrysaor/outlast/blob/main/ROADMAP.md">Roadmap</a>
</p>

## What happens if your service stops after a commit?

With outlast, you can save an order and queue its confirmation in the same `sqlx` transaction.
Roll back and neither write remains. Commit and another worker can send the confirmation,
even if the first process stops. If the first worker sent it before stopping, the receiver
can see it twice.

<p align="center"><img src="https://raw.githubusercontent.com/chrysaor/outlast/main/assets/how-it-works.svg" alt="Your service commits its data and a message in one transaction in PostgreSQL. Worker A takes the message under a lease and stops. The row is still there, so when the lease ends worker B takes it and sends it to your broker." width="860"></p>

Choose the transactional outbox, inbox, deadlines, sagas, event store or projections.
Workers run inside your Tokio service. They claim rows with `FOR UPDATE SKIP LOCKED`
and a lease measured by the database clock. You can start with a single feature and
use the PostgreSQL database you already run. No separate server or broker is required.

### Try a failure case

With Docker running, run one command from a checkout. Each example starts a temporary PostgreSQL database.

| What can go wrong? | Run it | Read the code |
| --- | --- | --- |
| A message arrives twice | `cargo run --example quickstart_inbox` | [Apply a balance change once](https://github.com/chrysaor/outlast/blob/main/outlast/examples/quickstart_inbox.rs) |
| A card charge fails after a seat is reserved | `cargo run --example trip` | [Release the seat](https://github.com/chrysaor/outlast/blob/main/outlast/examples/trip.rs) |
| A refund succeeds but the reply is lost | `cargo run --example refund` | [Recover the original result](https://github.com/chrysaor/outlast/blob/main/outlast/examples/refund.rs) |

## What it guarantees and what it does not

| Part | Guarantees | Does not guarantee |
| --- | --- | --- |
| `outbox` | A message exists when your transaction commits and never when it rolls back. `Transport::send` runs at least once for each message. The messages of one key are sent in the order of the commits that published them | Exactly once: a message can be sent again after a crash or after a lease ended. Order between keys. A limit on attempts: a message that never succeeds holds back its key until you `cancel` it. A dead letter table |
| `inbox` | The handling that commits happens once for each consumer and message id, while the record is kept | Any order. Records stay until you call `forget`, and a message is new again after that |
| `deadline` | A deadline is due by the database clock and never runs before. `DeadlineHandler::handle` runs at least once for each due deadline, and its writes on the connection it receives commit once | That a call outside the database runs once. An upper bound on how late a deadline runs. An order between deadlines. Retries for good: after `WorkerConfig::max_attempts` a deadline is marked failed and waits for you |
| `saga` | A step stores its state, its effects, its commands, its deadline and the inbox record of its message in one transaction. The steps of one instance run one after the other. A message id is applied once for each kind of saga | That a command is sent once: commands are sent at least once. A message for an instance in a state this version cannot read is not parked. Ended instances stay until you call `forget_ended` |
| `events` | An append commits with your transaction, at the version you expect. One event is stored for each event id. A reader that follows `read_all` sees each committed event once, in one order that never changes | `read_all` follows the order in which transactions began, not the order of their commits. A transaction that stays open holds every reader back. No snapshots and no subscriptions |
| `projection` | A named projection keeps its position in the transaction that wrote its rows, so an event is applied once. One runner holds a projection at a time, by a lease. An event the handler refuses stops the projection there and is counted | At least once to the handler. One runner, one event at a time. A read model is rebuilt under a new name, never in place |

Every part relies on one PostgreSQL database and on the transaction you pass. A send or a handler must finish within its lease, unless you enable renewal with `DispatcherConfig::extend_up_to` or `WorkerConfig::extend_up_to`.

[GUARANTEES.md](https://github.com/chrysaor/outlast/blob/main/outlast/GUARANTEES.md) says what each part guarantees and names the test that shows each guarantee. [LIMITS.md](https://github.com/chrysaor/outlast/blob/main/outlast/LIMITS.md) says where it stops.

## Performance

Measured on a new PostgreSQL 18.7 server on a GitHub runner with 4 CPUs. The latency of a message runs from `publish` to `Transport::send`, and that of a deadline from its due time to the write of its handler.

<p align="center"><img src="https://raw.githubusercontent.com/chrysaor/outlast/main/assets/wake-on-notify.svg" alt="p99 latency of a message. One message every 20 ms: 101.0 ms with polling alone, 4.5 ms with wake_on_notify. 8 producers publish 12,000 messages: 66.9 ms with polling alone, 9.4 ms with wake_on_notify." width="860"></p>

| Load | Result |
| --- | --- |
| 8 producers publish 12,000 messages | 3,221 publishes a second, p99 latency 66.9 ms |
| The same, with `outbox::wake_on_notify` | 2,924 publishes a second, p99 latency 9.4 ms |
| One message every 20 ms | p99 latency 101.0 ms |
| The same, with `outbox::wake_on_notify` | p99 latency 4.5 ms |
| One deadline every 20 ms over 500,000 waiting | p99 latency 3.3 ms |
| 12,000 deadlines due at once, 128 at a time | p99 latency 379 ms |
| The same, 32 at a time | p99 latency 779 ms |

The deadlines were analyzed before each run: [LIMITS.md](https://github.com/chrysaor/outlast/blob/main/outlast/LIMITS.md) says what a table that was never analyzed costs. [outlast-bench](https://github.com/chrysaor/outlast/blob/main/outlast-bench/README.md) says how to run each load and links the runs behind these numbers.

## Install

This is the second release candidate for 1.0. For the latest stable release, use `0.7`.

```toml
[dependencies]
outlast = "1.0.0-rc.2"
sqlx = { version = "0.9", default-features = false, features = ["postgres", "runtime-tokio"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread", "signal"] }
```

Every part is on by default. To take only some of them:

```toml
outlast = { version = "1.0.0-rc.2", default-features = false, features = ["outbox", "inbox"] }
```

## Example

Publish a message in the transaction that changes your data, and run a dispatcher that hands each message to your `Transport`, such as a Kafka producer. This program is whole: it creates the tables on a new database, charges a wallet and prints the message it publishes.

```rust
use outlast::outbox::{self, BoxError, Dispatcher, DispatcherConfig, Message, Transport};
use sqlx::PgPool;

struct Stdout;

impl Transport for Stdout {
    fn kinds(&self) -> Vec<String> {
        vec!["wallet-charged".to_owned()]
    }

    async fn send(&self, message: &Message) -> Result<(), BoxError> {
        println!(
            "{} {} {} {}",
            message.id, message.key, message.kind, message.payload
        );
        Ok(())
    }
}

async fn charge(pool: &PgPool, wallet: &str, amount: i64) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("UPDATE wallet SET balance = balance + $2 WHERE id = $1")
        .bind(wallet)
        .bind(amount)
        .execute(&mut *tx)
        .await?;
    outbox::publish(&mut *tx, wallet, "wallet-charged", &amount).await?;
    tx.commit().await
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pool = PgPool::connect(&std::env::var("DATABASE_URL")?).await?;
    for migration in outlast::migrations() {
        sqlx::raw_sql(migration.sql).execute(&pool).await?;
    }
    sqlx::raw_sql(
        "CREATE TABLE wallet (id text PRIMARY KEY, balance bigint NOT NULL);
         INSERT INTO wallet VALUES ('w1', 0)",
    )
    .execute(&pool)
    .await?;

    charge(&pool, "w1", 300).await?;

    let dispatcher = Dispatcher::new(pool, Stdout, DispatcherConfig::default());
    dispatcher
        .run(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await;
    Ok(())
}
```

Run it against a new database, and stop it with Ctrl-C:

```
docker run -d -e POSTGRES_PASSWORD=postgres -p 5432:5432 postgres:18
DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres cargo run
```

```
272092f1-99a5-4c1f-b233-e5dfe1fb8ab9 w1 wallet-charged 300
```

The message is sent at least once, so the receiver must drop a repeat by `Message::id`, for example with the `inbox` module.

## Migrations

outlast does not create its tables by itself. `outlast::migrations()` returns the migrations of every part that the features turn on, in the order it applies: outbox, inbox, deadline, saga, events, projection. Each part also has its own list, such as `outlast::outbox::MIGRATIONS`.

Apply each entry once, in order, with your migration tool. A later release adds new entries to the end of a part's list, so record an applied entry by its `part` and its `name`, not by its place in the whole list. A released entry keeps both, and its SQL. On a new database, without a migration tool:

```rust
async fn create_tables(pool: &sqlx::PgPool) -> Result<(), sqlx::Error> {
    for migration in outlast::migrations() {
        sqlx::raw_sql(migration.sql).execute(pool).await?;
    }
    Ok(())
}
```

The table names are fixed: `outlast_outbox`, `outlast_inbox`, `outlast_deadline`, `outlast_saga`, `outlast_event` and `outlast_projection`. To put them in another schema, set the `search_path` of the connections that migrate and use them.

## Features

| Feature | Module | What it does |
| --- | --- | --- |
| `outbox` | `outlast::outbox` | Stores messages in your transaction and sends them at least once, in commit order per key, through a `Transport` you write |
| `inbox` | `outlast::inbox` | Drops repeated messages, in the transaction that handles them |
| `deadline` | `outlast::deadline` | Stores deadlines in your transaction and runs each due one through a handler you write, with retries |
| `saga` | `outlast::saga` | Runs state machines whose steps each commit in one transaction with their effects, commands, deadline and inbox record. Turns on `outbox`, `inbox` and `deadline` |
| `events` | `outlast::events` | Appends events to streams in your transaction, at the version you expect, and reads every event in one order that never skips one |
| `projection` | `outlast::projection` | Follows every event for a named read model: the position commits with the rows, one runner at a time holds it by a lease, and `status` tells how far it is behind. Turns on `events` |
| `projection` | `outlast::relay` | Follows every event for a named relay and delivers each read to something outside the database, at least once, without a connection of the pool while it delivers |
| `failpoints` | | Stops a dispatcher or a saga step at a named place, for fault tests. Off by default. Brings the `fail-parallel` crate, and what this feature adds to the API can change in any release |

The default features are `outbox`, `inbox`, `deadline`, `saga`, `events` and `projection`.

## Requirements

- Rust 1.94 or newer.
- PostgreSQL 15 or newer. CI runs every test on PostgreSQL 15, 16, 17, 18 and 19.
- A `tokio` runtime and an `sqlx` 0.9 `PgPool`.

outlast is before 1.0. A patch release changes no public signature, raises none of these versions and adds no migration. A minor release may do so, and [CHANGELOG.md](https://github.com/chrysaor/outlast/blob/main/CHANGELOG.md) says what to change in your code. [ROADMAP.md](https://github.com/chrysaor/outlast/blob/main/ROADMAP.md) says what 1.0 promises about the API, the tables, Rust, PostgreSQL and sqlx, and what is left before it.

## Run the examples

Each part has a quickstart that runs as it is: it creates the tables, writes in a transaction, runs the worker once and prints the result. CI runs each of them as a test, so they stay in step with the API. Docker must be running, because the examples start PostgreSQL with Testcontainers. From a checkout of the repository:

| Part | Command | What it shows |
| --- | --- | --- |
| Outbox | `cargo run --example quickstart_outbox` | A charge and its message commit together; the dispatcher sends the message. |
| Inbox | `cargo run --example quickstart_inbox` | A message received twice changes the balance once. |
| Deadlines | `cargo run --example quickstart_deadline` | A deadline scheduled in a transaction expires a hold when it is due. |
| Event store | `cargo run --example quickstart_events` | Events appended to a stream in order, and an append at a stale version refused. |
| Long streams | `cargo run --example snapshot` | [Check a saved version and replay the events after it](https://github.com/chrysaor/outlast/blob/main/outlast/docs/events.md#restore-from-a-snapshot). |
| Projections | `cargo run --example quickstart_projection` | A projection keeps the balance of each wallet from its events. |
| Relay | `cargo run --example quickstart_relay` | Committed events are delivered to a broker in order. |
| Sagas | `cargo run --example trip` | A saga with two steps and a compensation. |
| Human approval | `cargo run --example refund` | [Wait for approval, expire or recover a lost reply](https://github.com/chrysaor/outlast/blob/main/outlast/examples/refund/README.md). |
| Operations | `cargo run --release --example recovery` | [Diagnose and recover stalled work](https://github.com/chrysaor/outlast/blob/main/outlast/examples/recovery/README.md). |

CI makes a new project from the Install section and the Example above and runs it. On 2026-12-23 its first message came 17.3 seconds after the start of the first build, every dependency included, on a runner of GitHub with the crates already downloaded.

[`examples/trip.rs`](https://github.com/chrysaor/outlast/blob/main/outlast/examples/trip.rs) is a saga with two steps and a compensation. It reserves a seat and charges a card, and releases the seat when the card is declined or does not answer in time:

```
cargo run --example trip
```

It prints the states each trip went through:

```
lisbon for 300: reserving-seat, charging-card, booked
tokyo for 2000: reserving-seat, charging-card, releasing-seat, cancelled
```

## Acknowledgments

The design draws on the transactional outbox pattern, Pat Helland's *Life beyond Distributed Transactions*,
NServiceBus, MassTransit and the PostgreSQL queues in Oban and River.

## Contributing

See [the contributor guide](https://github.com/chrysaor/outlast/blob/main/CONTRIBUTING.md) to run the checks locally.
[Report a bug](https://github.com/chrysaor/outlast/issues/new/choose) with a reproducible case.
For a vulnerability, follow the [private reporting instructions](https://github.com/chrysaor/outlast/blob/main/SECURITY.md).

## License

Licensed under either of the [Apache License, Version 2.0](https://github.com/chrysaor/outlast/blob/main/LICENSE-APACHE) or the [MIT license](https://github.com/chrysaor/outlast/blob/main/LICENSE-MIT), at your option. A contribution you submit for inclusion in outlast is licensed under both, without additional terms.
