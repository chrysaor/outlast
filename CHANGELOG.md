# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `saga::deliver_owned` takes your transaction by value and returns it on success for you to commit. It saves two statements. Use it only if earlier work in the transaction can roll back on error or cancellation.

### Changed

- A saga step that sends commands, stays open and leaves the deadline setting alone sends its last command and state update in one statement. This saves one round trip and keeps the savepoint.

## [1.0.0-rc.3] - 2027-01-03

The third release candidate for 1.0. To try it, set `outlast = "1.0.0-rc.3"`. The migrations and defaults are unchanged from rc.2.

### Fixed

- `saga::deliver` protects the entire step with a savepoint. A cancelled or failed step could leave an inbox receipt and partial effects if the caller committed anyway. Each successful call sends two extra statements. Median throughput fell 34% in the [local saga benchmark](outlast-bench/README.md#cost-of-protecting-a-saga-step). Roll back on error or cancellation and retry with the same message id.
- `saga::forget_ended` deletes ended instances and old inbox records in one statement so a failed second delete cannot leave the first committed.

### Added

- The `snapshot` example restores an application snapshot with `events::read_stream` and falls back to full replay when the saved event does not match.
- After scheduling an earlier deadline, call `DeadlineWorker::wake` to get a local handle or use `deadline::Notifier` with `deadline::wake_on_notify` across processes. Signal after commit. The default polling interval is unchanged.
- The `recovery` example times diagnosis, retry and verification for an ordered outbox, a failed deadline and a stopped projection.

### Changed

- When at most 32 keys remain in the outbox, a dispatcher checks only the first message of each key, even when it cannot send that message yet.

## [1.0.0-rc.2] - 2026-12-26

The second release candidate for 1.0. To try it, set `outlast = "1.0.0-rc.2"`. The library code and migrations are unchanged from rc.1.

### Added

- The `refund` example shows how a saga waits for human approval, expires and recovers a lost reply without applying a second refund.

## [1.0.0-rc.1] - 2026-12-26

The first release candidate for 1.0. To try it, set `outlast = "1.0.0-rc.1"`. The tables, migrations and defaults are unchanged from 0.7.3. The [roadmap](ROADMAP.md#before-10) lists the remaining checks for the stable release.

### Added

- `DispatcherConfig::extend_up_to` lets `run` and `run_once` renew a lease during a slow send. The default is `None`. A receiver must still handle repeats.
- `WorkerConfig::extend_up_to` lets a deadline worker extend the lease of the deadlines it is still working on, up to a time you set. A handler can then run longer than the lease, and a deadline whose worker died waits one lease and not the time of the slowest handler. It is `None` by default, and then nothing changes.
- LIMITS.md says that two runners of one projection whose work takes longer than the lease can stop each other, and that a projection taken over at `REPEATABLE READ` or `SERIALIZABLE` answers `Outcome::Stopped` in place of `Outcome::Fenced`. Tests now show these limits, what a clock that is set forward or back does, and what is left after a panic in a build with `panic = "abort"`.
- LIMITS.md has a section on failover and replicas, with a test for each line. A `Position` that you keep outside the database can pass new events after a failover that lost commits: keep it in the database of the events, or read again from an older one.

## [0.7.3] - 2026-12-24

### Added

- LIMITS.md says what becomes of a deadline that its own handler cancels, of two transactions that deadlock in `outbox::publish` or `saga::deliver`, and of a handler that panics in the middle of a statement, each with its test.
- LIMITS.md says what `inbox::receive`, `saga::deliver`, the dispatcher and the deadline worker do at `REPEATABLE READ` and `SERIALIZABLE`, each with its test.

### Changed

- A step of a saga sends one statement less: `saga::deliver` records the message and locks the instance in one. A message that an instance handles takes two statements in place of three, and one that starts an instance three in place of four, before what the step asks for. With the database a network away a step is faster by about a round trip. With the database on the same machine it was 8% slower at p50.

## [0.7.2] - 2026-12-24

No call, no table and no migration changes: `cargo update` is all it asks for. A worker with nothing to do asks less of the database.

### Added

- GUARANTEES.md says how many statements each call sends in your transaction, counted by the server.

### Changed

- A dispatcher that finds the outbox empty sends one statement at each poll in place of four, about 10 a second in place of 40 at the defaults. A runner of a projection or a relay with nothing to do sends two in place of three.

### Fixed

- LIMITS.md said that a worker with nothing to do sends one query for each poll. In 0.7.1 a dispatcher sends four statements and a runner three.

## [0.7.1] - 2026-12-23

No call, no table and no SQL changes: `cargo update` is all it asks for.

### Added

- The page of projections describes `outlast_projection`, and the page of each part gives the type of every column. GUARANTEES.md lists the names that outlast stores and sends. The pages of the inbox and of deadlines say that a name of yours must not begin with `durably-saga:`.

### Changed

- outlast builds with Rust 1.94 or newer, the minimum of sqlx 0.9, in place of 1.100. CI runs every test on 1.94.

### Fixed

- The Install section of the README asked for `outlast = "0.6"`, on which its Example does not compile. It asks for 0.7, and a test compares it with the version of the crate.

## [0.7.0] - 2026-12-23

This release has the breaks of the API that 1.0 needs, together. The tables, the SQL of the migrations and the behavior of the workers do not change.

### Added

- `Message::new`, `Deadline::new` and `Recorded::new` make the value that your `Transport`, `DeadlineHandler`, `Projection` or `Relay` receives, for a test without a database.
- `Backoff::new`.
- GUARANTEES.md says what holds while two releases work on one database, with tests that run the last release beside the current code.
- [ROADMAP.md](ROADMAP.md): what 1.0 will promise, what it needs first, and what a 0.x release may break. From 0.7.0 on, a patch release changes no public signature, raises no version that outlast needs and adds no migration entry.

### Changed

- `migrations()` and each `MIGRATIONS` hold a `Migration` with a `part`, a `name` and the `sql`, in place of the SQL alone. When you recorded an entry by its text, compare it with `sql`, which did not change.

  ```rust
  for sql in outlast::migrations() { sqlx::raw_sql(sql).execute(&pool).await?; }                         // 0.6
  for migration in outlast::migrations() { sqlx::raw_sql(migration.sql).execute(&pool).await?; }         // 0.7
  ```

- `Backoff`, `DispatcherConfig`, `WorkerConfig` and both `RunnerConfig` are `#[non_exhaustive]`, so that a later release can add a field. Start from the default and set your fields.

  ```rust
  let config = WorkerConfig { concurrency: 8, ..WorkerConfig::default() }; // 0.6

  let mut config = WorkerConfig::default();                                // 0.7
  config.concurrency = 8;
  config.backoff = Backoff::new(Duration::from_secs(1), Duration::from_secs(60));
  ```

- `saga::Error`, `events::AppendError` and the `Outcome` of the outbox, of deadlines and of projections are `#[non_exhaustive]`. A `match` on one of them needs a `_` arm.
- The structs that a call returns or a handler receives are `#[non_exhaustive]`: `Message`, `Waiting`, `LateMessage`, `Deadline`, `Overdue`, `FailedDeadline`, `LateDeadline`, `Recorded` and `Status`, and also `NewEvent` and `Undelivered`. Read their fields as before. Make one with its `new`, or with `Undelivered::all` and `Undelivered::after`.
- `Dispatcher::with_send_timeout(time)` is the field `DispatcherConfig::send_within`, `Some(time)`. The default stays no limit.
- `Recorded::payload_as` is `Recorded::payload`, as for a message and a deadline.
- `Recorded::recorded_at` is a `std::time::SystemTime` in place of a `time::OffsetDateTime`, and outlast no longer depends on `time`: with every part it adds 6 crates to a service that has sqlx and tokio, in place of 12. For the old type, enable the feature `std` of `time` and write `OffsetDateTime::from(event.recorded_at)`.
- `deadline::failed` takes the most deadlines to list, as `late` does: `failed(&pool, 100)`.
- `WorkerConfig::batch` is a `u32`, as in both `RunnerConfig`.
- `Runner::of_part` takes any `impl Into<String>` as the name, as `Runner::new` does.
- What the feature `failpoints` adds to the API can change in any release.

## [0.6.4] - 2026-12-19

### Added

- A quickstart example for each part, `quickstart_outbox`, `quickstart_inbox`, `quickstart_deadline`, `quickstart_events`, `quickstart_projection` and `quickstart_relay`, each run in CI as a test. The READMEs list them.

### Changed

- The claim of the outbox dispatcher compares `available_at` and `lease_until` with `(SELECT now())` in place of `now()`. PostgreSQL estimated `available_at <= now()` with the time at which it made the generic plan. With `plan_cache_mode = force_generic_plan`, a connection that made its plan while every message waited read the whole table for each claim: 1,024 ms for a claim in an outbox of 1,000,000 messages against 0.45 ms now (`outlast-bench --bin claim`). Under the default `auto` the claim was not slower. The plan now reads the primary key in order whenever it is made.
- outlast supports PostgreSQL 15 or newer, and CI runs every test on PostgreSQL 15, 16, 17, 18 and 19. The documents said that the `events` module needs 13 or newer, and the tests ran on 18.7 only; 13 and 14, which the PostgreSQL project no longer supports, are not tested. The tests of `outlast-testkit` take the tag of the `postgres` image from `OUTLAST_POSTGRES`.
- `events::append` of one event binds the event as single values in place of arrays, so PostgreSQL keeps one plan for it on each connection. With an array of one, the plan made for its values looked cheaper than the generic plan, so PostgreSQL planned the statement again on every append: 0.11 ms of its 0.17 ms. Eight workers append one event at a time 8% faster, with a p50 of 2.13 ms in place of 2.29 ms (`parts` in `outlast-bench` with `STATEMENTS=1`). What an append answers, and what it leaves in the transaction, do not change.

## [0.6.3] - 2026-12-18

### Changed

- `events::append` reads the stream and inserts its events in one statement. An append of one event takes one statement in place of two, and of several three in place of four (two without a transaction, in place of three). What an append answers, and what it leaves in the transaction, do not change; a batch that lost its place to another transaction reads the stream after the rollback to its savepoint, and in a `REPEATABLE READ` transaction answers the unique violation after one more try in place of at once.

### Fixed

- `events::append` no longer slows down as the store grows on a connection that began on a small store. The query that reads the head of the stream and checks the event ids is a prepared statement, and after five runs PostgreSQL keeps a generic plan; a generic plan made while the table was empty scanned the whole table for the event ids. The query now looks each event id up in its unique index, a plan that stays right at any size, so it is still prepared once and planned once for each connection. On a store of 160,000 events, eight workers append ten events at a time 3.4 times faster, with a p99 of 4.2 ms in place of 25 ms (`parts` in `outlast-bench`).

## [0.6.2] - 2026-12-18

### Changed

- The documents of `Dispatcher::with_send_timeout` no longer say that a timeout below the lease keeps each send within it. The lease starts at the claim, which in `run` can wait behind the writes of earlier results, and a dropped send may already have reached the receiver. The timeout makes a late send less likely; the order of a key at the receiver needs a receiver that records message ids, which LIMITS.md, Order, describes and a new test shows. The behavior did not change.

## [0.6.1] - 2026-12-18

### Added

- `Dispatcher::with_send_timeout` drops a send that has not finished in time and retries its message after its backoff, as after an error of the transport. With a timeout below the lease, no send outlives its lease, so a dispatcher no longer delivers a message of a key after later ones. Opt-in: without it a send runs until it finishes, as before.

### Changed

- The Example of the README is a whole program that creates the tables on a new database, publishes a message in the transaction of a business write and prints it from a dispatcher. It is `examples/first_message.rs`, and a test keeps it and the README the same. Its Ctrl-C needs the `signal` feature of `tokio`, which the Install section now lists. The README of the crate gains the row of the `relay` module, which only the README of the repository had.
- The README replaces "The throughput is not measured" with a Performance section: throughput and p99 of the outbox and of deadlines against pgmq on a GitHub runner, and `outlast-bench/README.md` links the runs behind each number.
- `tests/outbox.rs` shows what LIMITS.md says of a send that outlives its lease: the receiver of one key sees 1, 2, 1. A second test shows that a dispatcher whose send failed after its lease was taken over changes nothing in the row of the dispatcher that took it. The order cell of the outbox in GUARANTEES.md names the condition of the lease and links it.
- The documents of `Dispatcher`, `DispatcherConfig::concurrency` and `Dispatcher::run` no longer promise one send in flight per key and a stored result at shutdown without condition. One dispatcher with a `concurrency` above 1 can take over its own send that outlived its lease, and send the later messages of the key before it ends. A `run` that is shut down returns when the final write of its results fails, and those messages are sent again after their lease. Two tests show both. The behavior did not change.

## [0.6.0] - 2026-12-16

### Added

- `outbox::wake_on_notify` and `outbox::Notifier` wake dispatchers in other processes with `LISTEN/NOTIFY` after a publish commits, so a message no longer waits for `poll_interval`. Opt-in: polling stays the default and goes on beside it. On the Bench runner the p99 from publish to send fell from about 500 ms to about 4 ms on a trickle and from about 300 ms to about 11 ms on a burst, for about 8% of publish throughput on the burst. `outbox::CHANNEL` names the channel.

### Fixed

- `events::append` of several events writes all of them or none. When another transaction committed one of the event ids of the batch while the append waited for it, the append wrote the other events, answered `AppendError::Database`, and a caller that committed anyway stored a stream with a gap in its versions. It now inserts the batch in one statement without `ON CONFLICT`, under a savepoint. On a unique violation it rolls back to the savepoint and reads again, answers `AppendError::EventIdReused`, and the caller can commit its other writes. A batch is also whole when the future of `append` is dropped between two statements and outside a transaction, where some of its events could stay before. An append of several events in a transaction takes four statements, one more than before, and a subtransaction, and each conflict of a batch leaves a unique violation in the log of the server. Without a transaction it takes no savepoint and three statements: outside a transaction that sqlx began it first asks the server whether a transaction block is open, so a transaction begun with a `BEGIN` statement of your own gets the savepoint too.
- In a `REPEATABLE READ` or `SERIALIZABLE` transaction an append of several events that lost its place answers `AppendError::Database` after one more read, with the unique violation or, against another serializable transaction, a serialization failure, and the transaction stays usable: the append rolls back to its savepoint on any failure of the insert of a batch. It answered `AppendError::Database` with the transaction aborted.

### Changed

- `deadline::DeadlineWorker::run` sleeps until the due time of the next deadline it saw when that comes before `WorkerConfig::poll_interval`, so such a deadline runs at its due time and not at the next poll. The statement that takes due deadlines, in `run` and in `run_once`, reads that due time too, without a round trip of its own and looking no further ahead than `poll_interval`.
- `deadline::DeadlineWorker::run` runs several deadlines at the same time, as many as the new field `WorkerConfig::concurrency` says, each in a transaction of its own. It takes them in one statement. `run_once` is as it was.
- `deadline::WorkerConfig` has the field `concurrency`, 1 in `WorkerConfig::default()`. Code that names every field of the struct adds it.
- `deadline::DeadlineHandler` has the provided method `handle_many`, and `deadline::WorkerConfig` the field `batch`, 1 in `WorkerConfig::default()`. With `batch` above 1, `DeadlineWorker::run` hands up to `batch` deadlines to `handle_many` in one transaction. A batch that fails runs each of its deadlines that the worker still holds alone, one after another, and logs a warning; its delete skips rows that another transaction holds and tries them again for about 60 ms without waiting for a lock, so a caller cancelling deadlines of the batch meets no deadlock. Code that names every field of the struct adds it.
- The statements that take due deadlines and outbox messages find the rows they lease through the primary key under any plan. Under a generic plan, which PostgreSQL may cache for a prepared statement and which `plan_cache_mode = force_generic_plan` always uses, they read the whole table to find the rows they had picked, so each claim grew with the rows that wait: with about 190,000 deadlines waiting a claim took 11 to 14 ms and now takes under 1 ms, and with 100,000 messages waiting 6 to 12 ms and now about 0.5 ms. The plan of each statement is tested with `EXPLAIN (GENERIC_PLAN)`. `LIMITS.md` says what a claim of deadlines costs on a table that was never analyzed.
- The default `deadline::WorkerConfig::poll_interval` is 100 ms, down from 1 s, as for the outbox: a due deadline no longer waits up to a second for an idle worker. Each idle worker now runs about ten transactions a second that write nothing and flush nothing, in place of one. Set `poll_interval` to keep the old wait.
- The default `outbox::DispatcherConfig::poll_interval` is 100 ms, down from 500 ms. On the Bench runner (`outlast-bench --bin compare`, run 49187572219) the p99 from publish to send fell from about 500 ms to about 100 ms on a trickle and from about 476 ms to about 74 ms on a burst, with the same publish throughput and the same WAL for each message in a burst. Each idle dispatcher now runs about ten transactions a second that write nothing and flush nothing, in place of two. Set `poll_interval` to keep the old wait.
- `events::append` of one event takes two statements in place of three: it no longer sends an empty insert after the first event.

## [0.5.0] - 2026-12-11

### Added

- `outlast::relay`, with the feature `projection`: a `Runner` that follows `read_all` for a named relay and gives each read to your `Relay`, which delivers it to something outside the database. The runner reads, gives its connection back, delivers without one, and takes a connection again to move the position, on the condition that it still holds the lease and the position is where it read from. A `Relay` that delivered a part of a read says how many events with `Undelivered::after`, and a delivery that does not end within `RunnerConfig::deliver_within` is dropped. It delivers at least once: a handler of a projection that waited for a broker held a connection of the pool for as long as the broker took to answer.

## [0.4.0] - 2026-12-10

### Added

- `projection::Part` and `Runner::of_part`: a projection split into parts, each with a position and a lease of its own. Every stream belongs to one part by a hash of its kind and id, so the events of a stream reach one runner in order while the parts run at the same time, in one process or in several. A part passes the events of the other parts without a transaction for each.
- `RunnerConfig::together` and `Projection::apply_all`: the events of one read are applied in one transaction, one commit for a read in place of one for each event. An event the handler refuses rolls the read back and stops the projection at the first event of that read.

### Changed

- `RunnerConfig` has the field `together`, false in `RunnerConfig::default()`. Code that names every field of the struct adds it.

## [0.3.0] - 2026-12-10

### Changed

- `outbox::Dispatcher::run` sends several messages at the same time, as many as the new field `DispatcherConfig::concurrency` says and never two of one key. It deletes what it sent, stores the retries and takes the next messages in one transaction. It took one message, sent it and deleted it, with two commits for each. A message that was sent now stays in the outbox until that transaction commits, and a send that fails gives its lease back there, not in a statement of its own. `run_once` is as it was.
- `DispatcherConfig` has the field `concurrency`, 1 in `DispatcherConfig::default()`. Code that names every field of the struct adds it.
- The feature `outbox` brings `futures-util`.

### Fixed

- A dispatcher takes, deletes and retries messages through the indexes of `outlast_outbox` whatever the statistics of the table say. When PostgreSQL had analyzed the table while it was empty, the claim read the whole table, sorted it and took one message, so every claim cost more the longer the outbox was, and an outbox that had fallen behind did not catch up. The statements of a dispatcher now run in a transaction that turns off sequential scans, bitmap scans, sorts, hash joins and merge joins for itself.
- `Dispatcher::run` sees its shutdown also while it never runs out of messages.

### Added

- `outbox::Wake`, from `Dispatcher::wake`: call `wake` after a commit that published, and the dispatcher of this process looks for messages without waiting for its poll interval.

## [0.2.1] - 2026-12-09

### Fixed

- A saga stores its deadlines and its inbox records under `durably-saga:<kind>` again, the name 0.1.0 gave them. 0.2.0 renamed that stored name with the crate, so a saga on a database of 0.1.0 did not run a deadline that waited and took a message again that it had handled. A database that 0.2.0 wrote for a saga renames them back: `UPDATE outlast_deadline SET kind = replace(kind, 'outlast-saga:', 'durably-saga:') WHERE kind LIKE 'outlast-saga:%'` and the same for `consumer` of `outlast_inbox`.

## [0.2.0] - 2026-12-09

### Changed

- The crate is named `outlast`. It was `durably` in 0.1.0, one letter away from another crate on crates.io. The package, the library, the test kit `outlast-testkit` and every table, index and constraint the migrations create take the new name: `outlast_outbox`, `outlast_inbox`, `outlast_deadline`, `outlast_saga`, `outlast_event` and `outlast_projection`. A database that holds the tables of `durably` 0.1.0 renames them before it runs this version, see [Coming from durably 0.1.0](https://github.com/chrysaor/outlast/blob/v0.7.1/README.md#coming-from-durably-010) in the README of 0.7.1.

### Added

- `outlast::projection`: a `Runner` follows `read_all` for a named projection. The position moves in the transaction in which your `Projection` wrote its rows, one runner at a time holds a projection by a lease, an event the handler refuses stops the projection and is counted, and `status` tells the position, the failures and the lag. A read model is rebuilt under a new name. It adds the table `outlast_projection`.

## [0.1.0] - 2026-12-08

### Added

- The `durably` crate, with one module behind a feature of the same name for each part. Every part is on by default.
- `durably::outbox`: publish a message in your transaction, and send it at least once through a `Transport` you write, in commit order per key. `waiting`, `late` and `cancel` show and drop messages that do not get through.
- `durably::inbox`: drop a repeated message in the transaction that handles it, and `forget` old records.
- `durably::deadline`: schedule and cancel a deadline in your transaction, and run each due one through a `DeadlineHandler` with retries. `overdue`, `failed`, `late` and `run_again` show and restart deadlines that do not get through.
- `durably::saga`: state machines whose steps each commit in one transaction with their effects, commands, deadline and inbox record. `forget_ended` deletes ended instances.
- `durably::events`: append events to a stream at an expected version, read a stream, fold it with `load`, and follow every event with `read_all`.
- `durably::migrations()`, the SQL of every module that the features turn on, in the order it applies, and `MIGRATIONS` in each module.
- The `failpoints` feature, which stops a dispatcher or a saga step at a named place for fault tests.
- The example `trip`, a saga with two steps and a compensation.
- `GUARANTEES.md` and `LIMITS.md`, which say what durably guarantees, with the test for each guarantee, and where it stops.

[Unreleased]: https://github.com/chrysaor/outlast/compare/v1.0.0-rc.3...HEAD
[1.0.0-rc.3]: https://github.com/chrysaor/outlast/compare/v1.0.0-rc.2...v1.0.0-rc.3
[1.0.0-rc.2]: https://github.com/chrysaor/outlast/compare/v1.0.0-rc.1...v1.0.0-rc.2
[1.0.0-rc.1]: https://github.com/chrysaor/outlast/compare/v0.7.3...v1.0.0-rc.1
[0.7.3]: https://github.com/chrysaor/outlast/compare/v0.7.2...v0.7.3
[0.7.2]: https://github.com/chrysaor/outlast/compare/v0.7.1...v0.7.2
[0.7.1]: https://github.com/chrysaor/outlast/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/chrysaor/outlast/compare/v0.6.4...v0.7.0
[0.6.4]: https://github.com/chrysaor/outlast/compare/v0.6.3...v0.6.4
[0.6.3]: https://github.com/chrysaor/outlast/compare/v0.6.2...v0.6.3
[0.6.2]: https://github.com/chrysaor/outlast/compare/v0.6.1...v0.6.2
[0.6.1]: https://github.com/chrysaor/outlast/compare/v0.6.0...v0.6.1
[0.6.0]: https://github.com/chrysaor/outlast/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/chrysaor/outlast/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/chrysaor/outlast/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/chrysaor/outlast/compare/v0.2.1...v0.3.0
[0.2.1]: https://github.com/chrysaor/outlast/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/chrysaor/outlast/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/chrysaor/outlast/releases/tag/v0.1.0
