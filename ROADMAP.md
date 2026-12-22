# Roadmap to 1.0

outlast is before 1.0. This page says what 1.0 will promise, what a 0.x release may still break, and what must be true before 1.0.0 is released. It names no date: 1.0.0 comes when every row of [Before 1.0](#before-10) is done.

The aim is the one of [AGENTS.md](AGENTS.md#direction). On this road it reads: more convenient and lighter than the best tool for each part, shown by numbers that a check prints. Correctness comes first, and no row of this page may be bought with a guarantee.

## What 1.0 means

After 1.0 a team upgrades outlast without reading its code. Three rules carry that.

- The Rust API follows semver, and a tool checks it against the last release.
- The tables only grow. What one release wrote, every later release reads, and two releases work on the same tables at the same time.
- A minor release never asks for something that only shows when your service runs: no newer PostgreSQL, no migration entry for a call you already make, no other default. What it does ask for, such as a newer Rust, fails the build.

1.0 does not mean that every part is finished. What a minor release can add waits for one, see [After 1.0](#after-10).

## Until 1.0

| Release | May | May not |
| --- | --- | --- |
| A minor, such as 0.7.0 | Change a public signature, a default or a requirement, with a line in [CHANGELOG.md](CHANGELOG.md) that says what to change in your code. Add the migration entries that its code needs | Change a migration entry that was released. Need SQL that you run by hand on a table that exists. Lose or misread a row that an earlier release wrote. Weaken a guarantee without its row in [GUARANTEES.md](outlast/GUARANTEES.md), its test and a line in CHANGELOG.md |
| A patch, such as 0.7.1 | Fix a bug, also where the fix changes what a call answers in the case that was wrong | Change a public signature. Raise the Rust or the PostgreSQL it needs. Add a migration entry |

These rules begin with 0.7.0. The migration entries have not changed since 0.2.0, but 0.6.4, a patch, moved the oldest PostgreSQL that the documents name from 13 to 15. No test runs the code of two releases on one database yet: read CHANGELOG.md before you run two of them side by side.

The breaks that 1.0 needs come together, in as few minor releases as possible, starting with 0.7.0. Each has the code before and after in CHANGELOG.md. Release candidates follow, from 1.0.0-rc.1.

## The Rust API

From 1.0.0 every public item follows semver.

| Change | The least release that carries it |
| --- | --- |
| A fix that changes no signature | Patch |
| A new function, a new provided method of a trait, a new field or variant of a type marked `#[non_exhaustive]` | Minor |
| A new migration entry, for a new call or a new part | Minor |
| A higher minimum Rust, within [the rule below](#rust) | Minor |
| A new PostgreSQL major that outlast supports | Minor |
| A removed or renamed item, another signature, a new required method of a trait | Major |
| A new major of sqlx | Major |
| Another default of a config | Major |
| A PostgreSQL major that outlast no longer supports | Major |
| A migration entry that a call you already make needs | Major |
| A guarantee that is weaker or gone | Major |

A new field of a config has a default that leaves a worker as it was.

Not part of the API, and free to change in any release: the feature `failpoints` and what it brings, the text of an error and of a log line, the SQL that outlast sends, and the indexes and the names of the constraints of its tables.

## sqlx

sqlx is at 0.9. Its types are in nearly every signature of outlast: you pass your own `PgTransaction`, and a call answers `sqlx::Error`. outlast does not hide them, because the transaction you pass is the point. The Rust API guidelines ask that a crate at 1.0 has only public dependencies at 1.0 ([C-STABLE](https://rust-lang.github.io/api-guidelines/necessities.html#c-stable)). outlast does not wait for that, and says what follows from it.

- A major of outlast is for one major of sqlx. outlast 1 is for the sqlx of the day it is released, 0.9 today, and the next major of sqlx brings outlast 2. sqlx has made a new major every one to two years: 0.6 in June 2022, 0.7 in July 2023, 0.8 in July 2024, 0.9 in May 2026 ([crates.io](https://crates.io/crates/sqlx/versions)).
- A new major does not move your data. Its tables are those of the major before, with new entries at most. The last release of the old major and the first of the new one work on the same tables at the same time, so you deploy a new major like any release.
- CHANGELOG.md lists every change that a new major asks of your code.
- For six months after a new major, the newest release of the major before still gets fixes: for a bug that loses or repeats work, and for a vulnerability.

## The database

You will read the tables of outlast: for a dashboard, for an alert, for a question at night. So they are part of the promise.

| What | Promise |
| --- | --- |
| The names of the tables | Fixed: `outlast_outbox`, `outlast_inbox`, `outlast_deadline`, `outlast_saga`, `outlast_event` and `outlast_projection` |
| The columns that the page of a part lists under "The table" | Their names and types do not change, not with a new major. Their meanings stay within a major. Columns are added and never dropped. Name the columns you select: `SELECT *` sees the new ones |
| The rows | You read them. Only the API writes them. A row that you insert, update or delete yourself is outside every guarantee, unless a document gives the statement |
| The indexes, the names of the constraints, the plan of a query | Private. They change in any release |
| The names that outlast stores or sends | A new major keeps them: the consumer and the kind `durably-saga:<kind>` of a saga, the advisory lock on `outlast_outbox:` and the key, the channel `outlast_outbox`, the name and the hash of a `Part`, the two numbers of a `Position` |

### Migrations

1. An entry that was released never changes, not by one byte. Record an applied entry by its name or by its text.
2. An entry only adds: a table, a column that is nullable or has a default, an index. Every release of the same major runs on the tables after it, and so does the last release of the major before. So apply the entries first, start the new code after, and roll the code back without touching the tables.
3. Inside a major, the calls you already make work on the tables as its first release left them. A minor release adds an entry only for a new call or a new part, and the documents of that call name the entry.
4. A new major can need every entry that was released before it.
5. Every entry runs inside a transaction. A new index is created with `IF NOT EXISTS`, so that you can build it with `CREATE INDEX CONCURRENTLY` by hand before you apply the entry. CHANGELOG.md says for each new entry which lock it takes.

### Two releases on one database

Any two releases of one major can run their workers on the same tables at the same time. So can the last release of a major and the first of the next. Before 1.0 a test shows it: the workers of the last release run beside those of the current code.

Your own messages need the same care from you. `Transport::kinds`, `DeadlineHandler::kinds`, `Leave` and `Error::UnknownState` are there for it, and [GUARANTEES.md](outlast/GUARANTEES.md) names the test of each.

## The guarantees

Every row of [GUARANTEES.md](outlast/GUARANTEES.md) holds in every release of a major. A minor release can add a row, or lift a limit of [LIMITS.md](outlast/LIMITS.md). Only a major can weaken a row or take it away, and it changes the row, its test and CHANGELOG.md together. A limit that was always there and is found late goes into LIMITS.md in a patch release: the page then says what was true all along.

## Versions

### Rust

outlast asks for no newer Rust than its dependencies do, unless its own code needs one, and then only a release of Rust that has been stable for six months. The minimum rises in a minor or a major release, never in a patch, with a line in CHANGELOG.md. The `msrv` job builds with exactly the minimum.

Today the minimum is 1.100, the newest release on the day the crate began. sqlx 0.9.1 asks for 1.94, of March 2026. The library compiles on 1.95 with every feature (`cargo check`, 2026-12-23). Its tests have not run there, and 1.94 is not tried yet. Before 1.0 the minimum goes down to the lowest release that builds outlast.

Where the rule comes from:

- sqlx keeps, for a whole 0.x cycle, the second newest stable release of the day the cycle began ([FAQ](https://github.com/launchbadge/sqlx/blob/main/FAQ.md)).
- tokio asks for a release that is at least six months old, and raises it only in a minor release ([README](https://github.com/tokio-rs/tokio/blob/master/README.md#supported-rust-versions)).
- Cargo advises to treat a higher minimum as a minor change ([SemVer compatibility](https://doc.rust-lang.org/cargo/reference/semver.html#env-new-rust)). With resolver 3 it prefers the releases of a dependency that ask for no newer Rust than yours ([Rust version](https://doc.rust-lang.org/cargo/reference/resolver.html#rust-version)).

### PostgreSQL

outlast supports every major version that the PostgreSQL project supports on the day a major of outlast is released, and keeps each of them until its own next major. CI runs every test on each. A major that PostgreSQL releases later is supported from the first release of outlast whose CI ran every test on it.

Today that is 15 to 19, each tested on one minor release. The PostgreSQL project supports a major for five years, and 15 until November 2027 ([Versioning policy](https://www.postgresql.org/support/versioning/)).

Only PostgreSQL itself is tested. Nothing is promised for a database that only speaks its protocol.

### Releases of outlast

Fixes go into the newest release. For six months after a new major, the newest release of the major before gets them too, as [sqlx](#sqlx) says. [SECURITY.md](SECURITY.md) says the same from 1.0 on.

## Convenient and light

Each row is something a user feels. The numbers of today were read or counted on 0.6.4, on 2026-12-23, and a row says where nothing was measured. Most of the checks do not exist yet: they are what 1.0 needs.

| What a user feels | 0.6.4 | For 1.0 | The check |
| --- | --- | --- | --- |
| Servers and processes beside your service and PostgreSQL | None | None | The Example of the README runs with a database and nothing else |
| What the migrations put into your database | 6 tables with their indexes and constraints, in 10 entries. No function, no trigger, no extension | Tables, columns and indexes only | A test fails on an entry that creates a function, a procedure, a trigger or an extension |
| Tools to install before the first message | None: the Example applies the entries itself | None | The job `adoption` |
| Lines to add to `Cargo.toml` | 3: `outlast`, `sqlx`, `tokio` | 3 | The job `adoption` uses the Install section as it is |
| Crates that outlast adds to a build that has `sqlx` and `tokio` as the Install section lists them | 12 with every part. 1 with `inbox` alone. 6 with `outbox`, `deadline` or `saga` alone. 12 with `events` or `projection`: 6 of them are `time` and what it needs, for one field | No more than today, and 6 with every part once that field no longer needs `time` | A step `weight` of `make verify` counts `cargo tree -e normal` of a crate with and without outlast, and fails above the numbers kept in the repository |
| Code for a first message | 53 lines, the Example of the README | No more | A test counts the lines of `examples/first_message.rs` |
| Time from `cargo run` to the first message, the first build included | 15 s with 0.6.3, once, by hand, on a laptop ([README](README.md#run-the-examples)) | A number from the CI runner for each release, in [outlast-bench](outlast-bench/README.md). The first runs set the budget | The job `adoption` makes a new crate, takes the Example and the Install section as they are, and fails when no message is printed |
| Time that outlast adds to a clean build | Not measured | A number from the CI runner for each release | The job `adoption` builds the crate with and without outlast |
| Settings you must choose before a worker runs | None: each of the 4 configs has a `Default`, and every example runs on it | None | The examples, which CI runs |
| Releases of Rust that build sqlx 0.9 and not outlast, by their `rust-version` | 6: 1.94 to 1.99 | None | The `msrv` step |
| Statements that a call sends in your transaction | Written and tested for `events::append`: 1 for one event, 3 for several | Written and tested for every call that writes in your transaction | A row of GUARANTEES.md for each |
| Queries of a worker with nothing to do, at the defaults | About 10 a second for a dispatcher and for a deadline worker, 1 a second for a runner. Read from the defaults, not measured | Measured, and LIMITS.md says the same as the code | A test counts them |
| What an upgrade inside a major asks of you | Nothing is promised | `cargo update` | The semver step and the test of two releases on one database |

Where the best players stand on the first rows, read from their own documents on 2026-12-23:

| Player | What you run or install beside your service and its database | Source |
| --- | --- | --- |
| Debezium | In the common case Kafka Connect, a service of its own beside Kafka. Else Debezium Server, or an engine inside a Java application | [Architecture](https://debezium.io/documentation/reference/stable/architecture.html) |
| MassTransit | A message broker, which its outbox does not replace. A delivery service takes the messages from the tables of the outbox to it | [Transactional outbox](https://masstransit.massient.com/documentation/patterns/transactional-outbox) |
| Watermill | A Forwarder that your Go program starts. It takes the messages from the database and publishes them to a broker | [Forwarder](https://watermill.io/advanced/forwarder/) |
| River | A client in your process, for Go, Java, Ruby, Rust or TypeScript, and a command line tool that applies its migrations | [Docs](https://riverqueue.com/docs) |
| Oban | A library in the supervision tree of your Elixir application, on PostgreSQL 14 or newer, MySQL or SQLite | [Oban](https://oban.hexdocs.pm/Oban.html) |
| pgmq | SQL objects or an extension in PostgreSQL 15 to 18, and no worker of its own | [README](https://github.com/pgmq/pgmq) |
| Temporal | The Temporal Server, four services, with a Persistence store and a Visibility store for it | [Temporal Service](https://docs.temporal.io/temporal-service), [Deployment](https://docs.temporal.io/self-hosted-guide/deployment) |
| Restate | A server of its own: one binary that keeps its state on its own disk | [Server](https://docs.restate.dev/server/overview.md) |
| KurrentDB | A database of its own | [README](https://github.com/kurrent-io/KurrentDB) |
| Marten | A .NET library on PostgreSQL | [Introduction](https://martendb.io/introduction.html) |
| outlast | Nothing: a library in your process and six tables in your database | [README](README.md) |

On the first row River, Oban, pgmq and Marten are level with outlast: none of them needs a server beside the database. MassTransit and Watermill run in your process too and deliver to a broker, as a dispatcher of outlast delivers to whatever your `Transport` sends to. NServiceBus and Axon are left out, because what they need was not read. The time to a first message was measured against pgmq only, and the two took about the same ([outlast-bench](outlast-bench/README.md#adoption)). This page claims no more than that.

In Rust, none of the three crates that AGENTS.md names is at 1.0: obix is at 0.22.4, eventastic at 0.5.0 and outbox-core at 0.6.0. River has a client for Rust, [riverqueue](https://crates.io/crates/riverqueue) 0.6.0. It asks for Rust 1.95, and the Rust client of pgmq for 1.94, where outlast asks for 1.100 ([crates.io](https://crates.io), 2026-12-23).

## Before 1.0

Each row is done when its check passes in CI. The rows on the API break code, so they come in 0.x minors, see [Until 1.0](#until-10).

| What | Done when |
| --- | --- |
| A config takes a new field without a break | `Backoff`, `DispatcherConfig`, `WorkerConfig` and both `RunnerConfig` are `#[non_exhaustive]`. `Backoff` has a constructor. The documents build a config from `Default` and set its fields |
| An error or an outcome can gain a case | `saga::Error`, `events::AppendError` and the three `Outcome` enums are `#[non_exhaustive]`. `Receipt`, `Delivery`, `Expected` and `Appended` stay closed, and their documents say that a new answer is a new major |
| A struct can gain a field | `Message`, `Deadline`, `Recorded`, `NewEvent`, `Status`, `Waiting`, `Overdue`, `FailedDeadline`, `LateMessage`, `LateDeadline` and `Undelivered` are `#[non_exhaustive]`. `NewEvent` and `Undelivered` are built with the constructors they have. `Message`, `Deadline` and `Recorded` get one, for the tests of your transport and your handlers |
| One name for one thing | `Recorded::payload`, like `Message::payload` and `Deadline::payload`. The time a send gets is a field of `DispatcherConfig`, as `deliver_within` is one of the relay. `batch` has one type. `new` and `of_part` take the name in one way |
| Nothing public that no document shows a use for | `Panics::caught` and `Panicked` are private, and `Panics::count` stays. `deadline::failed` takes a limit, like every other list |
| sqlx is the only public dependency below 1.0 | `Recorded::recorded_at` is a `std::time::SystemTime`, and the feature `events` no longer brings `time`. The feature `failpoints` is outside semver, and the README says so |
| A migration entry has a name | `migrations()` and each `MIGRATIONS` give the part, the name and the SQL of an entry |
| A tool checks semver | A step of `make verify` and a job of CI run `cargo semver-checks` against the last release |
| Every table is documented, and the documents match the tables | The page of each part has "The table" with the name, the type and the meaning of each column, `outlast_projection` included. A test compares these with the columns that the migrations create. The README names all six tables |
| The names that outlast stores or sends are written down | One section lists them, and a test pins each. Today tests pin the name of a saga and the part of a stream, not the lock of a key nor the channel. The pages of the inbox and of deadlines say that a consumer or a kind of yours must not begin with `durably-saga:` |
| Two releases work on one database | A test runs the workers of the last release beside those of the current code on the same tables, for the outbox, the deadlines and a projection. It loses nothing, and repeats and reorders only what GUARANTEES.md allows |
| Rows of an older release are read | A test applies only the first entry of each part, writes rows, applies the other entries and runs the workers |
| Every test that a document names exists | A step of `make verify` fails on a name without a test |
| Each number has its benchmark | Issue 12 is closed, or what is left of it is a line of LIMITS.md |
| The rules are where a user looks | The Requirements of the README and "Supported versions" of SECURITY.md say what this page says, and link it |
| Every row of [Convenient and light](#convenient-and-light) | Its check passes |
| 1.0.0 is a release candidate that nothing was changed in | `cargo semver-checks` and the diff of `outlast/migrations` show no change between the last candidate and 1.0.0 |

## After 1.0

A minor release can add these, so none of them holds 1.0 back. None is promised: each is decided by the three steps of [AGENTS.md](AGENTS.md#direction).

- An append of a batch in one round trip, as a choice. It needs a function in your database, so the default path stays without it (issue 56).
- A wake for deadline workers, as `wake_on_notify` gives one to dispatchers.
- A lease that is extended while a send or a handler runs.
- Snapshots for `events::load`.
- A test for each line of "What no test covers" in LIMITS.md that a test can reach, such as two publishers that deadlock and a build with `panic = "abort"`.

## Not planned

- A backend other than PostgreSQL: SQLite (issue 20), memory (issue 21), a wide-column store (issue 24).
- A function, a trigger or an extension that the default path needs in your database.
- A server or a broker of its own.
