# The limits of outlast

This page says what outlast does not guarantee and where it stops. What they guarantee, with the test for each guarantee, is in [GUARANTEES.md](GUARANTEES.md).

Each limit is read from the source or shown by a test. [What no test covers](#what-no-test-covers) lists the limits that only the source shows.

## A message that never succeeds holds back its key

The outbox retries a message until it is sent. It has no limit on attempts.

- A dispatcher takes only the oldest message of a key. While that message fails, the later messages of its key wait, and the other keys keep going. `tests/outbox.rs`: `a_failing_message_is_retried_with_growing_delays_and_holds_back_the_rest_of_its_key`.
- When the visible messages have up to 32 keys, the dispatcher checks only the oldest message of each key. With 33 or more keys it can still search past a long backlog to find another key. `tests/statements.rs`: `a_dispatcher_skips_the_tail_of_a_blocked_key_among_up_to_32_keys`.
- A message that can never be sent, such as one its receiver always refuses, blocks its key until someone calls `cancel`, which deletes it unless a dispatcher is sending it. outlast never calls it by itself: the application decides who may drop a message, what else finishes its work, and records it. A send that failed before may have reached the receiver.
- A message whose send panics every time is such a message. Inside `Dispatcher::run` it is retried like one that fails, so it blocks its key and no other.
- You see it through `outlast::outbox::waiting`, whose age does not go back when the message is retried, and through `outlast::outbox::late`, which lists it with `attempts` and `last_error`.

## No dead letter

No module moves work it gave up on to another table.

- The outbox never gives up, see above.
- The deadline worker gives up after `WorkerConfig::max_attempts`. The deadline stays in `outlast_deadline` with `failed_at` set and does not run by itself. `failed` and `late` list these deadlines, `run_again` makes one due at once with all its attempts, and `cancel` deletes one. Nothing calls `run_again` for you: the application decides who may, and records it. With `max_attempts` at `u32::MAX` a deadline is never marked failed and is retried for good, and `overdue` and `late` then show the deadline that keeps failing, since the time it was first due.
- A saga does not park a message. A message for an instance in a state this version cannot read fails with `Error::UnknownState`, and the caller must not acknowledge it, so it waits in the broker it came from.
- An instance of a saga that waits with no deadline, or whose deadline failed, waits until a message arrives. Nothing ends it.

## Work can happen more than once

- `Transport::send` runs twice when a dispatcher dies between the send and the delete, and when a send outlives its lease. `tests/outbox_failpoints.rs` shows two sends at the fail point `outbox-after-send`.
- `DeadlineHandler::handle` runs again after an error, a crash or a lease that ended. Only its writes on the connection it receives are undone.
- A command of a saga is a message of the outbox, so its receiver gets it at least once.
- A message that `forget` or `forget_ended` deleted the record of is a first message when it arrives again. A message that starts a saga starts it again once the instance and the record are both gone.

[GUARANTEES.md](GUARANTEES.md#what-your-code-must-make-idempotent) says what makes each of these safe.

## Cancellation during a write

If you stop awaiting a write, roll back the transaction you passed in.
PostgreSQL may already have executed a statement when its reply is lost.
In particular, committing after cancelling `inbox::receive` can record
a receipt before your handler runs. Keep the receipt and your work in
the same transaction and retry with the same message id.

- The [single-statement calls](GUARANTEES.md#the-statements-a-call-sends) can take effect in full. A batch of events is one insert. See [events](docs/events.md) for the state of the transaction after a cancelled append.
- [`saga::deliver`](docs/saga.md#if-delivery-is-interrupted) has a savepoint. Roll back the outer transaction even if the step rolled back, since locks and earlier writes can remain.
- A deadline handler and a projection update their rows and finish the work in a worker-owned transaction. Cancelling the worker before commit rolls that transaction back. A claimed lease can remain until expiry.
- An outbox send or a relay delivery can finish before the worker records its result. The receiver must handle repeats.

## Work can be dropped

- `deliver` keeps the record of a message id for the kind of saga, not for the instance. A message id that reaches a second instance of the same kind is `Delivery::Duplicate` there and changes nothing, so a sender that gives one id to a message for several instances moves only the first. `tests/saga.rs`: `a_message_id_is_one_message_for_every_instance_of_a_kind`.

## Order

- The outbox keeps the order within a key and no order between keys.
- The order within a key holds only while each send finishes within its lease. A dispatcher whose send outlives its lease can deliver its message after the dispatcher that took the message over has sent later messages of the key: the receiver sees 1, 2, 1. One dispatcher with a `concurrency` above 1 can do it alone: it takes the message again into a free slot. `tests/outbox.rs`: `a_dispatcher_whose_send_outlives_its_lease_sends_its_message_after_later_ones_of_its_key`, `a_running_dispatcher_takes_over_its_own_send_that_outlives_its_lease`.
- `DispatcherConfig::send_within` drops a send that runs longer and retries its message. A timeout below the lease makes a late send less likely and does not rule it out: the lease starts at the claim, which in `run` can wait behind the writes of earlier results, and a dropped send may already have reached the receiver, which can apply it after later messages of the key. `tests/outbox.rs`: `a_send_that_outlasts_the_send_timeout_is_dropped_and_retried_while_the_dispatcher_holds_the_lease`, `a_running_dispatcher_whose_send_timeout_is_below_its_lease_never_sends_a_key_out_of_order`. `tests/outbox_receiver.rs`: `a_receiver_that_records_message_ids_applies_a_key_once_and_in_order_when_a_timed_out_send_lands_late`.
- A receiver that records the message id in the transaction of its effect, as `inbox::receive` does, applies the messages of a key once and in order, when its transport returns `Ok` only after the receiver took the message: a message is sent again until a send returns `Ok`, and the next message of its key waits for that, so a late copy finds its id recorded. The record has to outlive every repeat, so call `forget` only for messages older than any send that can still land. A message published again is a new message with a new id: to apply it once, the receiver needs an id of its own in the payload, such as a business request id.
- A deadline worker takes the deadline that has been due the longest, but several workers finish in any order, and a deadline that is tried again runs after younger ones. Do not rely on an order between deadlines.
- The inbox orders nothing.
- `read_all` of the events module follows the order in which the transactions began, not the order of their commits and not the order of `recorded_at`. It does not tell which of two streams changed first.

## No upper bound on a delay

- At least once means that a message is tried until it is sent, not that it is sent soon. A retry waits `Backoff::first`, doubled after each failed attempt, up to `Backoff::max`.
- A worker with nothing to do asks the database again after its poll interval, 100 milliseconds for a dispatcher and for a deadline worker when you change nothing. After commit, the caller can use a local `Wake` or notify workers listening in other processes. A write alone sends no notification.
- A deadline runs at its due time or later, never before. How much later depends on the poll interval, on the number of workers and on the deadlines before it.
- A row whose worker died waits until its lease ends, 60 seconds when you change nothing.
- A step of a worker that fails, such as a query against a database that is down, is tried again after the poll interval, without a growing delay.
- `read_all` returns nothing of a transaction that began after one that is still open. A transaction that stays open, in any database of the server, holds every reader back until it ends.

## Leases and clocks

- A dispatcher with `DispatcherConfig::extend_up_to` or a deadline worker with `WorkerConfig::extend_up_to` can renew a lease. Otherwise a send or a handler must finish within `DispatcherConfig::lease` or `WorkerConfig::lease`. With `WorkerConfig::batch` above 1, one lease covers the whole batch and, when it fails, each of its deadlines run alone after it.
- `DispatcherConfig::extend_up_to` limits attempts per send. Subtract the lease, divide by a third of the lease and round down, with zero attempts for a nonpositive budget or zero interval. Failed and skipped attempts count. A send that joins a running group can wait up to two intervals for its first renewal. A blocked thread, a slow round or an unavailable connection can delay a renewal past expiry. The budget is approximate. Only `send_within` times out the send. A finished send waiting for its result to commit has no further renewals scheduled. Dropping the dispatcher stops scheduling renewals, though a statement already sent can still commit. At stricter isolation a concurrent update can abort the round with a serialization failure.
- `WorkerConfig::extend_up_to` needs one connection of the pool more than `WorkerConfig::concurrency`, for the time of a statement, and for as long as another session locks the table `outlast_deadline`, as a `CREATE INDEX` does. Without a free one, or when a handler blocks its thread, nothing is extended and the lease ends as without it. The time is counted in extensions by a timer of the process, so a deadline can be held somewhat longer or shorter than it says. `tests/deadline_lease.rs`: `a_worker_without_a_free_connection_extends_nothing_and_is_fenced`.
- Two runners of one projection whose `apply` always takes longer than the lease can stop each other for good: each takes the position when the lease of the other ends, and the other is rejected. Set `RunnerConfig::lease` above the slowest `apply`. `tests/projection.rs`: `two_runners_whose_handlers_outlast_the_lease_reject_each_other_and_the_projection_stays`.
- A worker is not stopped when its lease ends. A process that was paused and wakes after its lease goes on with what it was doing: the send still reaches the receiver, and the handler still makes its calls to other services. Only its writes to the database are rejected, by the lease token.
- Every time comes from the clock of the database. When that clock is set back, for example after a failover to a server whose clock is behind, a lease and a due time last longer by that amount. When it is set forward, a lease ends early and another worker takes the row while the first still works. The writes of the first are rejected, and what it did outside the database happens twice. A message published while the clock is behind waits for the older one of its key, so the order of the key holds. `tests/clock.rs`: `a_clock_set_forward_ends_a_lease_early_and_only_the_worker_that_took_the_row_commits`, `a_clock_set_back_makes_a_lease_and_a_due_time_last_longer_and_nothing_is_lost`, `a_clock_set_back_between_two_writes_changes_neither_the_order_of_a_key_nor_of_the_events`.
- `now()` is the time the transaction began. A deadline that you schedule late in a long transaction is due earlier than `after` from that moment, and a record of the inbox is as old as the beginning of the transaction that wrote it.

## The worker loop

- `DeadlineWorker::run` runs as many deadlines at once as `WorkerConfig::concurrency` says, 1 when you change nothing, and takes the next ones only when all of them returned. `run_once` takes one row.
- A batch of `WorkerConfig::batch` deadlines that fails runs again one deadline at a time, so one deadline that keeps failing costs its whole batch a second run on every attempt, and its neighbours make their calls outside the database twice. A deadline that another transaction holds locked for more than about 60 ms after the batch ends, such as one a caller is cancelling, makes the batch run again one deadline at a time too, and a batch that meets a shorter lock commits up to about 60 ms later. Two batches whose handlers lock the same rows of yours in different orders can deadlock; PostgreSQL ends one of them, which then runs again one deadline at a time. `Dispatcher::run` sends as many messages at once as `DispatcherConfig::concurrency` says, 1 when you change nothing, all on the task that called it.
- `run` does not stop a step in the middle. A send or a handler that hangs keeps its worker from doing anything else and from seeing the shutdown.
- `run` outlives a panic only in a process that unwinds. A process built with `panic = "abort"` ends at the first panic, and its rows wait for their leases and for another process. Nothing counts that panic, and no error is written into the row. `tests/abort.rs`: `a_process_built_to_abort_ends_at_the_first_panic_and_its_rows_wait_for_their_leases`.
- `run` catches a panic of a transport or a handler and retries the row. It does not repair what the panic left behind: a lock that the transport or the handler holds in its own fields stays poisoned, and a value it changed halfway stays that way, for the next send or run. `tests/limits.rs`: `a_lock_that_a_handler_held_when_it_panicked_stays_poisoned_for_the_next_runs`, `a_lock_that_a_transport_held_when_it_panicked_stays_poisoned_for_the_next_sends`. A handler that panics in the middle of a statement on its connection is rolled back once that statement ended. `tests/limits.rs`: `a_handler_that_panics_in_the_middle_of_a_statement_is_rolled_back_and_retried`.
- A panic in a step outside the transport or the handler is counted and the worker goes on, but the row the step had taken keeps its lease, 60 seconds when you change nothing, and no error is written into it. `tests/limits.rs`: `a_worker_outlives_a_panic_outside_its_handler_and_the_deadline_waits_for_its_lease`.
- `run_once` catches nothing. A panic of a transport or a handler unwinds into its caller, and the row waits for its lease.
- The count of panics lives in the process. It starts at 0 with each process and is lost when the process ends, so read it as a rate.
- `run` returns only when its shutdown future completes. If the task that runs it is cancelled or its runtime stops, nothing in outlast says so: watch the task.

## Waking on notify

- `outbox::wake_on_notify` and `deadline::wake_on_notify` need `LISTEN`. PgBouncer in transaction mode and RDS Proxy do not support it: there `wake_on_notify` returns an error, and workers keep polling.
- Each listener holds one pool connection while it runs. A deadline notification wakes all workers listening on `outlast_deadline`, even for other kinds. A worker may find nothing due.
- A process can stop after commit and before notifying. A missed wake can cost a deadline the full poll interval. `tests/deadline.rs`: `a_missed_wake_leaves_the_deadline_for_the_next_poll`.
- Woken dispatchers poll more often during a burst. On the Bench runner, eight producers published about 8% fewer messages a second with `Notifier` and `wake_on_notify` than with polling alone.
- A notify is lost when it is sent while no listener is connected, such as during a cut of the connection, and when the notify of a `Notifier` fails, which it logs. The message waits for the next poll. `tests/outbox.rs`: `a_dispatcher_whose_listening_connection_was_cut_hears_notifies_again`.
- `Notifier` sends at most one notify every `Notifier::SPACING` (5 ms), and a busy pool can delay it further. `Notifier::new` spawns a task and needs a Tokio runtime.
- `Notifier` folds calls only among clones of one notifier. Each notification wakes every listener on its channel.

## One database

- outlast writes into the database of the transaction you pass. A change in another database, a message broker or another service is not part of that transaction.
- Every worker of a table reads the same table, so the workers of all your processes share one PostgreSQL server for it. outlast does not split a table over servers.
- The table names are fixed. outlast takes no prefix and no schema name: set the `search_path` of the connections.
- A copy of `outlast_event` into another server keeps its transaction numbers. Before you append there, the transaction counter of the new server must be above the highest of them, see [The table of the events docs](docs/events.md#the-table).

## Failover and replicas

- A commit that the promoted server never got is gone, as for every table of yours. What one transaction wrote is gone together: a message, a deadline or an event never stays without the business change it was written with. When the replica is synchronous, no commit that returned is lost, and the workers go on once their pools reach the promoted server. `tests/failover.rs`: `running_workers_go_on_after_a_failover_and_lose_nothing_that_a_synchronous_replica_has`.
- When the replica was behind, work whose end was lost is done again: a message is sent again, a deadline runs again, and the inbox takes a message it had recorded for a new one. So a receiver in this database that saw a message before the failover handles it again, and its first effect in the database is gone with the record. A receiver elsewhere needs the message id. `tests/failover.rs`: `a_failover_to_a_replica_that_was_behind_undoes_whole_transactions_and_repeats_their_work`.
- After such a failover a `Position` that you keep outside the database can be above the positions of new events, because the promoted server uses the lost transaction numbers again. `read_all` after it then passes those events without a word. Keep the position in the database of the events, as projections and relays do, or read again from a position older than the failover. `tests/failover.rs`: `a_position_kept_outside_the_database_can_pass_events_written_after_a_failover_that_lost_some`.
- A replica takes no writes, so no worker runs on it: each step answers the error 25006 and is tried again. `read_all`, `projection::status`, `outbox::waiting` and `deadline::overdue` work there and answer what the replica has. `tests/failover.rs`: `the_calls_that_only_read_work_on_a_replica_and_the_workers_do_not`.

## Locks

- A runner that took a projection over does not interrupt a handler of the runner before it that is still at work. Where both write the same row it waits for that transaction to end.
- A handler of a projection that never succeeds stops its projection for good. Nothing skips the event. Fix the handler, or rebuild under a new name with a handler that takes the event.
- `publish` takes a transaction-scoped advisory lock on a hash of `outlast_outbox:` and the key. Two transactions that publish for the same two keys in opposite orders can deadlock, and PostgreSQL aborts one of them with the error 40P01: nothing of it is published, and you run it again. `tests/limits.rs`: `two_publishers_that_deadlock_lose_one_transaction_whole_and_it_can_run_again`. Two keys with the same hash wait for each other without need. The lock shares the 64-bit advisory lock space of the database with the advisory locks of your own code.
- `deliver` locks the row of its instance. A transaction that locks rows before it calls `deliver`, while another step of the instance locks the same rows after it, can deadlock. So can two transactions that each call `deliver` for the same two instances in opposite orders. Roll back the entire transaction that receives the deadlock error. Locks taken before the step can remain held after rollback to its savepoint. `tests/limits.rs`: `two_steps_that_deadlock_lose_one_whole_and_its_message_is_handled_when_it_comes_again`.
- A handler must not `cancel` the deadline it runs. The worker then finds the deadline gone and rolls the run back, the cancellation with it. The deadline keeps its lease, runs again when the lease ends, and is failed after `WorkerConfig::max_attempts`, with no error of the handler written into it. To end a deadline, return `Ok` from its handler. `tests/limits.rs`: `a_deadline_that_its_handler_cancels_is_rolled_back_and_runs_again_until_it_is_failed`.

## Stricter isolation levels

- In a `REPEATABLE READ` or `SERIALIZABLE` transaction, `inbox::receive` and `saga::deliver` that waited for another transaction answer a serialization failure (40001) when that transaction commits, where `READ COMMITTED` answers a repeat or handles the message. A failed inbox insert aborts the transaction. The savepoint in `saga::deliver` leaves the snapshot stale. Roll back the entire transaction and try the message again in a new one. The second try answers as `READ COMMITTED` does. `tests/isolation.rs`: `a_repeat_that_waited_for_the_first_fails_to_serialize_and_is_a_repeat_when_it_is_tried_again`, `a_step_that_waited_for_another_fails_to_serialize_and_is_handled_when_it_is_tried_again`.
- Dispatchers and deadline workers whose connections default to one of these levels keep their order and lose no work, but their own statements can fail to serialize against each other. A round that fails is tried again. A deadline whose handler ran and whose end failed to serialize waits for its lease to end and has used an attempt, so it can reach `max_attempts` though its handler never failed. Leave the pool of a worker at `READ COMMITTED`. `tests/isolation.rs`: `running_dispatchers_send_every_message_in_the_order_of_its_key`, `running_deadline_workers_commit_every_deadline_once`.
- Runners of projections and relays whose connections default to one of these levels take every event in order and lose none. A projection that was taken over while it applied an event is rolled back there too, but its `run_once` answers `Outcome::Stopped` in place of `Outcome::Fenced`, because its write fails to serialize. The failure is not counted in `status`, which belongs to the runner that took over. `tests/isolation.rs`: `running_projections_and_relays_take_every_event_in_order`, `a_runner_that_was_taken_over_is_rejected_and_the_event_is_applied_once`.
- A deadline worker with `WorkerConfig::extend_up_to` extends nothing when its pool defaults to one of these levels, and logs a warning: the transaction of a handler that began before the extension could not delete its deadline. A handler that raises the level of its own transaction is not seen, and its end fails to serialize after an extension. `tests/deadline_lease.rs`: `a_worker_at_a_stricter_isolation_level_extends_nothing_and_commits`. A caller at one of these levels that cancels a running deadline can meet a serialization failure after an extension too.
- At `SERIALIZABLE` a call that only reads, such as `outbox::waiting`, can fail to serialize too. Call it again.
- What `events::append` answers there is under [Growth](#growth).

## Growth

- `outlast_inbox` grows by one row for each message and consumer, and `outlast_saga` by one row for each instance, until you call `forget` and `forget_ended`.
- `outlast_projection` keeps one row for each name until you call `remove`. The rows of a read model are yours to drop.
- `outlast_event` only grows. `load` reads a stream from its first event. The application owns the state, format and validity of any [snapshot](docs/events.md#restore-from-a-snapshot) it uses with `read_stream`.
- `saga::deliver_owned` returns the transaction only on success. Errors and cancellation roll back all earlier writes in that transaction too. Retry the entire transaction. A duplicate does not roll back writes outside the step.
- Each `saga::deliver` uses a savepoint, including for duplicates. A step that writes consumes a subtransaction id. Keep transactions with many steps short. After a cancellation roll back the whole transaction and retry with the same message id. See [If delivery is interrupted](docs/saga.md#if-delivery-is-interrupted).
- An append of several events takes a subtransaction of the caller's transaction, with a transaction id of its own. PostgreSQL keeps 64 subtransactions that wrote for each transaction in shared memory, and a released savepoint keeps its place there ([Subtransactions](https://www.postgresql.org/docs/current/subxacts.html)). A transaction with more, its own savepoints included, can slow the snapshots of every session until it ends. On PostgreSQL 17 and later `subtransaction_buffers` sizes the cache behind it, and the `Subtrans` row of `pg_stat_slru` shows when it is read from disk.
- An append of several events that meets another append fails one insert on a unique violation and reads again. Each such conflict leaves an error line in the log of the server.
- sqlx does not tell a transaction begun with a `BEGIN` statement of your own apart from no transaction. Outside a transaction that sqlx began, an append of several events asks the server by comparing `statement_timestamp()` with `transaction_timestamp()` in a statement of the simple query protocol, where the two are equal only outside a transaction block. That is one more statement for such an append. `tests/events.rs`: `a_batch_in_a_transaction_begun_outside_sqlx_that_lost_its_place_goes_after_and_leaves_it_usable`, `an_append_of_several_events_without_a_transaction_takes_two_statements`.
- In a `REPEATABLE READ` or `SERIALIZABLE` transaction an append that lost its place answers `AppendError::Database`, for which `should_retry` is false. A batch answers the unique violation, or a serialization failure against another serializable transaction, and leaves the transaction usable. One event answers a serialization failure and the transaction is aborted. Retry in a new transaction ([Serialization Failure Handling](https://www.postgresql.org/docs/current/mvcc-serialization-failure-handling.html)). `tests/events.rs`: `a_batch_in_a_repeatable_read_transaction_that_lost_its_place_answers_the_database_error`, `a_batch_in_a_serializable_transaction_that_lost_its_place_to_another_leaves_the_transaction_usable`, `one_event_in_a_repeatable_read_transaction_that_lost_its_place_aborts_the_transaction`.
- A failed deadline stays until you delete it.

## Throughput

- A projection, or one part of it, is applied by one runner on one connection, one event in one transaction unless `RunnerConfig::together` is set. Parts run at the same time, and each of them reads every event to find its own.
- The number of parts is fixed in the name of each part. A projection with another number of parts starts at the first event.
- The events of two streams in two parts are not applied in the order of `read_all`. Only the events of one stream are.
The [README](README.md#performance) and [outlast-bench](../outlast-bench/README.md) give the throughput and the latency under a few loads, with the machine of each. Your load is not one of them: measure it.

What the source says:

- `Dispatcher::run_once` takes one row and commits twice for the message it delivers, once to take it and once to delete it. `Dispatcher::run` deletes what it sent, stores the retries and takes the next messages in one transaction, so the more it sends at once the fewer commits a message costs, and one commit for each message is the most. A message that was sent stays in the outbox until that transaction commits. When a dispatcher dies before that commit, the message is sent again after the lease.
- A deadline worker commits twice for each deadline, once to take it and once for the handler with the delete.
- A step of a saga is one transaction of yours that writes the inbox record, the row of the instance, a row of the outbox for each command and the deadline.
- A worker with nothing to do still asks the database at each poll interval. A dispatcher and a deadline worker send one statement, by default ten times a second. A runner of a projection or a relay sends two, by default once a second, and one of them writes its lease. `tests/statements.rs`: `a_worker_with_nothing_to_do_sends_one_or_two_statements_at_each_poll`. While the outbox holds a message that cannot be sent yet, such as one that waits for its retry, each poll of a dispatcher sends five.
- The statement that takes due deadlines filters them by kind. On a table that PostgreSQL has not analyzed, such as a new one that receives many deadlines at once, the planner guesses that few rows match, and each claim sorts every due deadline in place of reading the first ones of the index, about 1 ms for 12,000 due deadlines. It ends when autovacuum analyzes the table, which by default it does once 50 rows and 10% of the table have changed since the last analyze, at its next round, up to a minute later, or when you run `ANALYZE outlast_deadline` yourself.

## What no test covers

These limits and assumptions are read from the source. No test shows them.

- The clock of a server is never moved. `tests/clock.rs` puts a `now()` of its own before that of PostgreSQL and moves that one, so it shows what outlast does with the time it reads, and not what PostgreSQL does.
- The tests run at `READ COMMITTED` but those of `tests/isolation.rs`, one of `tests/deadline_lease.rs` and three appends of `tests/events.rs`. The tests run on one minor version of each PostgreSQL major version from 15 to 19, and no older one. The replica of `tests/failover.rs` follows by streaming replication. No test runs through a tool or a cloud service that fails over by itself, or with two servers that take writes at once.
- The [shared database tests](GUARANTEES.md#two-releases-on-one-database) cover the current code with the last release and selected cases with 0.7.3. They do not run every pair of releases.
- CI enforces no latency bound under load. The [sustained outbox benchmark](https://github.com/chrysaor/outlast/blob/main/outlast-bench/README.md#sustained-writes-behind-a-busy-key) measures a finite backlog with a fast receiver. It leaves the delay with your transport and arrival rate to measure.
