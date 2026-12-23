# AGENTS.md

Rules for agents that work in this repository or review a change to it. People follow the same rules, which [CONTRIBUTING.md](CONTRIBUTING.md) explains with the commands.

outlast is a library. It runs inside the services of its users, in their transactions, in processes that can stop at any time. What [outlast/GUARANTEES.md](outlast/GUARANTEES.md) promises is the product, and [outlast/LIMITS.md](outlast/LIMITS.md) says where it stops.

## Direction

outlast is to be the library that a team building an event-driven system reaches for whenever it needs one: the outbox, the inbox, deadlines, sagas, the event store and projections, trusted around the world for work that has to survive retries, restarts and concurrent workers. A developer adopts one part with PostgreSQL, sqlx and Tokio, keeps their own transaction, and knows exactly what happens when a process stops.

The aim is to be ten times better than the best tool for each part, and verified ten times better, not claimed. The tools to beat today:

| Part | Best players |
| --- | --- |
| Outbox | Debezium with its outbox router, the outboxes of MassTransit and NServiceBus, Watermill |
| Jobs and deadlines on PostgreSQL | River, Oban, pgmq |
| Sagas and durable workflows | Temporal, Restate, the sagas of MassTransit and NServiceBus |
| Event store and projections | KurrentDB (EventStoreDB), Marten, Axon |
| In Rust | obix, eventastic, outbox-core |

Ten times better is counted on what a user feels: statements and round trips for each operation, throughput and p99 under the same load on the same machine, the time from `cargo add` to a first message sent, the processes and servers to run beside the database (none), and how exactly a document says what happens on a crash, each with a test. Ten times better is the sum of what a user gains, not one measure alone: five times easier to adopt and five times faster count together as ten. No single measure has to reach ten times, and none of them may be bought with correctness. A claim of a number names the benchmark that shows it.

A change is verified ten times better only after three steps:

1. Check that it was built right: its tests, its benchmark against the best player on the same machine, and a review.
2. Decide whether it is worth putting out into the world: it serves users of event-driven systems beyond the case that started it, and its gain is worth its cost to maintain and to operate.
3. Drop it when it is not. A change that fails step 1 or 2 is not merged, and the branch is closed with the reason written in its pull request or issue.

When work hits a bottleneck or a hard problem, read this section again before choosing a way out. Ask how the best player for that part solves it, and what solution would be verified ten times better on the measures above without giving up correctness.

Demanding systems, such as payment software, drive its failure scenarios and its tests. It stays useful to teams that build any other kind of system.

| Goal | How to choose between solutions |
| --- | --- |
| Earn trust | Every public guarantee has a test. Each document says where a guarantee stops and what the caller must do there. |
| Make it faster with little effort | Remove round trips, copies and lock time that are not needed first. Compare p50, p95 and p99 under the same load. |
| Keep adoption simple | Prefer a small change behind the API that exists. A new feature solves a problem that keeps coming back and is worth its dependencies and its cost to operate. |
| Keep responsibilities clear | outlast owns the mechanics of transactions and delivery. The application owns its business identities, its accounting, its compensation and the contracts of its messages. |

When goals conflict, correctness comes first. Among options that are equally safe, take the smallest change that is easy to maintain and has a benefit you can measure.

## Work

- `make verify` is the gate that CI runs. `make verify STEPS="fmt clippy"` runs a subset. The tests start PostgreSQL in a container, so Docker must run. When the Docker socket is not found, set `DOCKER_HOST` from `docker context inspect`.
- Write the failing test first, then the code. A test of a race holds the other transaction open and waits until PostgreSQL shows a lock wait, never a sleep. Run such a test several times before you push.
- A change to a guarantee changes its test and its row in `outlast/GUARANTEES.md` together. A new limit goes into `outlast/LIMITS.md`. A change that a user notices adds a line to Unreleased in `CHANGELOG.md`.
- No comments in code. Public items have doc comments.
- Code, documents and commit messages are English, in ASCII. The `english` step fails on any other character.
- `main` takes changes only through a pull request, and every job of CI must pass: `checks`, `clippy`, `test`, `msrv`, `adoption`, and `postgres` on each PostgreSQL version. Work on a branch, push it and open the pull request.
- Do not publish a release, push a `v*` tag or run `cargo publish` unless the owner asks for it in the conversation, each time.

## Code Review Rules

Review a change as if two processes run it at once, any process stops between two statements, and the caller drops the future at any `.await`. Report a finding with the order of events that leads to the wrong result: which transaction does what, and when. Leave out style and what `make verify` already checks.

### Writes in the caller's transaction

- A call that writes runs on the executor the caller passes, and its writes commit or roll back with that transaction. Report a write that commits on its own, such as one on another connection of the pool, unless the documents of the call say so.
- No statement boundary may hold part of a write that the caller could commit, because a dropped future or an error the caller ignores ends the call there. Safe path: one statement, or a savepoint that is released or rolled back before the call returns.
- An error that the documents call safe to go on from leaves the transaction usable. Report a failed statement without a savepoint around it, which aborts the transaction, so that a later commit rolls back silently. Check the isolation levels too: `REPEATABLE READ` and `SERIALIZABLE` answer a race with errors that `READ COMMITTED` never shows, such as 40001 in place of 23505.
- A call that may run without a transaction stays correct there. A savepoint outside a transaction block is an error and leaves a line in the log of the server.

### Time, leases and order

- Due times, leases and ages are written and compared with `now()` in SQL. Report a use of the clock of the process for them.
- `now()` is the time the transaction began, read from a clock that can step back. Report a test that compares `now()` or a stored time of two transactions: it fails on a machine whose clock steps. Compare within one transaction.
- A worker learns that its lease ended only when its write names a token that changed. Report a write of a result that does not check the token.

### Schema and compatibility

- A migration that was released never changes. A change to a table is a new entry at the end of the `MIGRATIONS` of its module.
- The public API follows semver from the last release. Report a change of a public signature, of the meaning of a documented error, or of a table that a released version reads, without a line in `CHANGELOG.md`.
- Values reach SQL as bound parameters. Report SQL text built from a value at run time.

For a change of a dependency, a workflow or how a value reaches SQL or a log, ask the questions of [SECURITY.md](SECURITY.md#review-of-a-change) too.
