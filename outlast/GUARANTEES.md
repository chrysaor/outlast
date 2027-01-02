# What outlast guarantees

This page says what each module of outlast guarantees, what it relies on to do so, and what your code must provide. Every guarantee names the test that shows it. What outlast does not guarantee is in [LIMITS.md](LIMITS.md).

The paths of the tests are relative to the `outlast` directory of the repository. [Versions](#versions) names what the tests run on, and [The fault tests](#the-fault-tests) the commands that run them.

## At a glance

| Module | How often your code runs | Order | What a crash leaves |
| --- | --- | --- | --- |
| `outbox` | `Transport::send` runs at least once for each message, and more than once after a crash or a lease that ended | The messages of one key in the order of the commits that published them, while each send finishes within its lease, which `DispatcherConfig::send_within` makes more likely and does not ensure ([Order](LIMITS.md#order)). No order between keys | The message, until a send returned `Ok` and the delete committed |
| `inbox` | The handling that commits happens once for each consumer and message id, while the record is kept | None. It only drops repeats | The record, if your transaction committed |
| `deadline` | `DeadlineHandler::handle` runs at least once for each due deadline. Its writes on the connection it receives commit once | None that you can rely on | The deadline, until a handler succeeded and its transaction committed |
| `saga` | The writes of a step commit once for each message id. Its commands are sent at least once | The steps of one instance run one after the other, and its commands are sent in the order of the steps | The state of the last step that committed, with its commands and its deadline |
| `events` | An event is stored once for each event id | The events of one stream by version. `read_all` has one order that never changes | Every event of a transaction that committed |
| `projection` | `Projection::apply` runs at least once for each event. Its writes on the connection it receives commit once, with the position | The order of `read_all`, one event at a time | The rows and the position of the last event whose transaction committed |

## What every module relies on

- **One PostgreSQL database and your transaction.** Every write that you start runs on the executor that you pass. A guarantee that says "commits together" holds only when you pass your transaction, and only for tables in that database.
- **The default isolation level.** The guarantees below are tested at `READ COMMITTED`, except where a row names another level. The calls that wait for another transaction and then answer by its outcome, `receive`, `deliver` and `append`, rely on reading what that transaction committed. At `REPEATABLE READ` and `SERIALIZABLE` they answer a database error instead, and [LIMITS.md](LIMITS.md#stricter-isolation-levels) says what to do there.
- **The clock of the database.** Every due time, retry time, lease and age is written with `now()` and compared with `now()` in SQL. No module reads the clock of the process, so workers whose clocks disagree still agree on what is due and which lease has ended. `now()` is the time the transaction began, so a deadline scheduled late in a long transaction counts from the beginning of that transaction.
- **Row locks and `FOR UPDATE SKIP LOCKED`.** A worker takes a row in one statement, and two workers never take the same row at the same time.
- **A lease and its token.** A worker that takes a row writes a random token and `now() + lease` into it. Another worker takes the row when `now()` is past that time, and writes its own token. A worker is not told that its lease ended. It learns it when it writes its result: the write names the token, and matches no row when the token changed.

## What a lease assumes about clocks

- The worker finishes within the lease. A dispatcher or deadline worker with `extend_up_to` renews while it works. It writes `now() + lease` in SQL as a claim does. A timer of the process decides when it sends that, never how long a lease is.
- The clock of the database moves forward at an even rate. The lease is one database time compared with a later one, so the clock of a worker plays no part.
- A lease protects the row and nothing else. What a worker did outside the database before it learned that its lease ended has happened: a message was sent, a service was called.

`tests/deadline.rs`: `a_deadline_is_due_by_the_database_clock` shows that a due time is the `now()` of the database plus the delay. `tests/clock.rs` moves the `now()` that outlast reads, see [LIMITS.md](LIMITS.md#leases-and-clocks).

## What your code must make idempotent

| Your code | Why it can run more than once | What makes it safe |
| --- | --- | --- |
| `Transport::send` | A dispatcher that dies after the send and before the delete leaves the message, a dispatcher whose lease ended sends next to the one that took the message over, and a send that panicked is tried again | The receiver drops a repeat by `Message::id`, which is the same on every attempt, for example with the `inbox` module |
| `DeadlineHandler::handle` and `DeadlineHandler::handle_many` | It runs again after an error, after a panic, after a crash and after a lease that ended. With `WorkerConfig::batch` above 1, the work of a deadline runs again when another deadline of its batch fails | Its writes on the connection it receives roll back with every run that does not complete. Make every call outside the database idempotent |
| `Saga::perform` | The step runs again when its transaction rolled back, and a deadline that lost against a message runs its step and is rolled back | Write only through the connection it receives. A call outside the database from `perform` is not undone |
| `Saga::start`, `Saga::handle`, `Saga::timeout` | They run on every attempt of a step | They decide and do nothing else: no read, no write, no call |
| The message id you give `receive` and `deliver` | A repeat is found only by its id, and `deliver` keeps one record for each kind of saga, not for each instance | Use the id the sender stored with the message, such as the one `outlast::outbox::publish` returned. A new id for each arrival makes every repeat a first message. One id given to two instances of a kind reaches only the first |
| The id of a `NewEvent` | The cause of an event can arrive twice | Derive the id from the cause with `NewEvent::with_id`. The store keeps one event for each id |

## Outbox

| Guarantee | Relies on | Test |
| --- | --- | --- |
| A message exists when the transaction that published it commits, and never when it rolls back | Your transaction | `tests/outbox.rs`: `publishing_commits_and_rolls_back_with_the_callers_transaction` |
| A message is sent at least once. A dispatcher that dies at any of the six fail points loses no message, and the message is sent at most twice | The delete runs only after `send` returned `Ok`, and the lease lets another dispatcher take the message | `tests/outbox_failpoints.rs`: `a_message_whose_dispatcher_dies_at_any_point_of_a_send_is_never_lost_and_is_sent_at_most_twice`, `a_message_whose_dispatcher_dies_around_storing_a_retry_is_never_lost_and_is_sent_once`. `tests/outbox.rs`: `a_message_whose_dispatcher_died_while_sending_it_is_sent_by_another_after_the_lease` |
| The messages of one key are sent in the order of the commits that published them | `publish` takes `pg_advisory_xact_lock` on the key, and a dispatcher takes only the oldest message of a key | `tests/outbox.rs`: `messages_of_one_key_from_concurrent_transactions_are_sent_in_commit_order`, `a_locked_head_never_exposes_its_successor_when_the_number_of_keys_changes` |
| Dispatchers that race for the same messages send each one once, in order within a key | `FOR UPDATE SKIP LOCKED` and the lease | `tests/outbox.rs`: `dispatchers_racing_for_the_same_messages_send_each_once_and_in_order_per_key` |
| A message that fails is tried again after a delay that doubles up to a ceiling. It holds back the later messages of its key, and the other keys keep going | `available_at`, by the database clock | `tests/outbox.rs`: `a_failing_message_is_retried_with_growing_delays_and_holds_back_the_rest_of_its_key`. `src/worker.rs`: `the_delay_doubles_after_each_attempt_up_to_its_ceiling` |
| A dispatcher that finishes after another took its message over changes nothing in the table and answers `Outcome::Fenced`, whether its send succeeded or failed. A send that succeeded has sent the message twice | The lease token, in the delete and in the retry | `tests/outbox.rs`: `a_dispatcher_that_finishes_after_its_lease_was_taken_over_is_rejected`, `a_dispatcher_whose_send_failed_after_its_lease_was_taken_over_changes_nothing` |
| With `DispatcherConfig::extend_up_to`, a send keeps its message while renewals succeed before expiry, including during shutdown. A hung send runs out of renewals. A new token prevents an old send from renewing the lease | A finite number of attempts, each matching the row and token with `FOR UPDATE SKIP LOCKED` | `tests/outbox.rs` - `a_dispatcher_extends_a_send_even_while_draining_on_shutdown`, `run_once_stops_extending_a_hung_send_and_is_fenced`, `a_dispatcher_extends_its_sends_together_skipping_locked_and_reclaimed_rows`. `tests/statements.rs` - `enabling_extensions_adds_no_statement_to_a_short_send` |
| A message carries the id that `publish` returned on every attempt, and the attempts are counted from 1 | `message_id` and `attempts` in the row | `tests/outbox.rs`: `a_message_carries_the_id_it_was_published_with_on_every_attempt` |
| A dispatcher leaves a message of a kind it does not know, and the later messages of its key, to a dispatcher that knows it | `Transport::kinds` | `tests/outbox.rs`: `a_dispatcher_leaves_unknown_kinds_and_the_rest_of_their_key_to_a_newer_dispatcher` |
| `waiting` counts the messages that are not sent and measures the age of the oldest since it was published. A retry does not make it younger | `published_at`, by the database clock | `tests/outbox.rs`: `a_message_that_keeps_failing_waits_since_it_was_published_however_often_it_is_retried` |
| `late` lists the messages published longer ago than an age that are not sent yet, the oldest at the head and no more than a limit, each with its attempts, its last error and the time since it was published | `published_at`, by the database clock | `tests/outbox.rs`: `late_lists_the_messages_published_longer_ago_than_an_age_oldest_first_and_no_more_than_the_limit` |
| `cancel` deletes a message that is not sent yet, in the caller's transaction, so it is never sent and the next message of its key goes. It returns `false` and changes nothing for a message that is gone and for one a dispatcher is sending | The lease in the row | `tests/outbox.rs`: `a_cancelled_message_is_never_sent_and_the_rest_of_its_key_goes_on`, `a_message_that_a_dispatcher_is_sending_is_not_cancelled` |
| `Dispatcher::run` sends what is published until its shutdown future completes | The loop of `run` | `tests/outbox.rs`: `a_running_dispatcher_sends_what_is_published_until_it_is_shut_down` |
| `Dispatcher::run` sends as many messages at once as `DispatcherConfig::concurrency` says and never two of one key, also next to other dispatchers, while each send finishes within its lease. A send that outlives it can be taken over by the same dispatcher, as by another ([Order](LIMITS.md#order)) | A claim takes only the oldest message of each key, with `FOR UPDATE SKIP LOCKED` | `tests/outbox.rs`: `a_running_dispatcher_sends_as_many_messages_at_once_as_its_concurrency_and_one_of_a_key`, `running_dispatchers_that_share_an_outbox_send_each_message_once_and_in_order_per_key` |
| `Dispatcher::run` writes fewer transactions than it sends messages | The deletes, the retries and the next claim share one transaction | `tests/outbox.rs`: `a_running_dispatcher_writes_in_fewer_transactions_than_it_sends_messages` |
| A message that fails among others is retried and holds back only its key | The retry is stored with the lease token of its claim | `tests/outbox.rs`: `a_message_that_fails_among_others_is_retried_and_holds_back_only_its_key` |
| A dispatcher that is shut down finishes the sends it started, writes their results once and takes no more. When that write fails, `run` returns and the message is sent again after its lease | The loop of `run`, and the lease | `tests/outbox.rs`: `a_dispatcher_that_is_shut_down_finishes_the_sends_it_started_and_deletes_them`, `a_dispatcher_shut_down_when_its_last_result_cannot_be_stored_leaves_the_message_to_its_lease` |
| A dispatcher that runs `wake_on_notify` sends a message published and notified by another process without waiting for its poll interval, also after its listening connection was cut | `LISTEN` on `CHANNEL`, opened again after a cut | `tests/outbox.rs`: `a_dispatcher_that_listens_sends_a_message_notified_by_another_process_without_waiting_for_its_poll_interval`, `a_dispatcher_whose_listening_connection_was_cut_hears_notifies_again` |
| Calls of `Notifier::notify` from many tasks at once fold into one or two notifies, and a call that comes during the spacing after a notify is still sent | The task of the notifier, a queue of one and `Notifier::SPACING` | `tests/outbox.rs`: `notifies_from_many_tasks_at_once_fold_into_few_and_one_asked_during_the_spacing_is_still_sent` |
| A dispatcher reads no row of the outbox without an index, also when the table was analyzed while it was empty and grew afterwards | The transaction of the dispatcher turns off the plans that read the whole table | `tests/outbox.rs`: `a_dispatcher_that_started_on_an_empty_outbox_does_not_read_all_of_one_that_grew` |
| A dispatcher that never runs out of messages still shuts down | The loop of `run` | `tests/outbox.rs`: `a_dispatcher_that_never_runs_out_of_messages_still_shuts_down` |
| A dispatcher whose `Wake` is called looks for messages at once | `tokio::sync::Notify` | `tests/outbox.rs`: `a_dispatcher_that_is_woken_looks_for_messages_without_waiting_for_its_poll_interval` |
| A transport that panics inside `Dispatcher::run` does not end the dispatcher. The panic is counted in `Dispatcher::panics`, and the message is retried like one whose send failed: its lease is given back with the next write of the dispatcher, the attempt counts, the delay grows and `last_error` says `panicked: ` with the message of the panic. The later messages of its key wait for it, and the other keys keep going | `Panics::caught` around `Transport::send`, and unwinding | `tests/outbox.rs`: `a_transport_that_panics_is_retried_like_one_that_failed_and_the_dispatcher_goes_on` |
| A panic anywhere else in `Dispatcher::run` is counted too and does not end the dispatcher. The messages it had taken keep their lease and wait for it to end | `Panics::caught` around the send and around the write | `tests/outbox_failpoints.rs`: `a_running_dispatcher_that_panics_outside_its_transport_goes_on_and_the_message_waits_for_its_lease` |

## Inbox

| Guarantee | Relies on | Test |
| --- | --- | --- |
| The first `receive` of a message id by a consumer answers `Receipt::First`, a later one `Receipt::AlreadyProcessed`, and each consumer name keeps its own records | The primary key `(consumer, message_id)` | `tests/inbox.rs`: `a_message_received_a_second_time_is_already_processed` |
| The record rolls back with the handling of its message, so the message is handled again | Your transaction | `tests/inbox.rs`: `a_receipt_rolls_back_with_the_handling_of_its_message` |
| A repeat that arrives while the first is handled waits for it. It is `AlreadyProcessed` when the first commits and `First` when the first rolls back, so one handling commits | `INSERT ... ON CONFLICT DO NOTHING` waits for the transaction that holds the same key | `tests/inbox.rs`: `a_repeat_that_arrives_while_the_first_is_handled_is_already_processed_once_it_commits`, `a_repeat_that_arrives_while_the_first_is_handled_takes_over_when_the_first_rolls_back` |
| `forget` deletes what a consumer received before an age, oldest first, at most `limit` rows, and leaves the other consumers alone. Two calls at once do not wait for each other | `received_at`, by the database clock, and `FOR UPDATE SKIP LOCKED` | `tests/inbox.rs`: `forget_deletes_what_the_consumer_received_before_the_age_and_keeps_the_rest`, `forget_deletes_the_oldest_first_and_no_more_than_the_limit`, `a_forget_does_not_wait_for_the_rows_another_forget_is_deleting` |
| A message whose record was forgotten is `Receipt::First` when it arrives again | Nothing: this is the price of `forget` | `tests/inbox.rs`: `a_forgotten_message_is_the_first_again` |

## Deadlines

| Guarantee | Relies on | Test |
| --- | --- | --- |
| `schedule` and `cancel` commit and roll back with your transaction | Your transaction | `tests/deadline.rs`: `scheduling_and_cancelling_commit_and_roll_back_with_the_callers_transaction`, `a_cancelled_deadline_never_runs` |
| A deadline is due by the clock of the database, and does not run before | `now()` in SQL | `tests/deadline.rs`: `a_deadline_is_due_by_the_database_clock` |
| Workers that race for the same due deadlines run each one once | `FOR UPDATE SKIP LOCKED` and the lease | `tests/deadline.rs`: `workers_racing_for_the_same_due_deadlines_run_each_one_once` |
| `DeadlineWorker::run` runs as many deadlines at once as `WorkerConfig::concurrency` says, each once and, with `WorkerConfig::batch` at 1, in a transaction of its own | One statement takes them under one lease, and each handler commits alone | `tests/deadline.rs`: `a_running_worker_runs_as_many_deadlines_at_once_as_its_concurrency_and_each_once` |
| With `WorkerConfig::batch` above 1, `DeadlineWorker::run` hands up to `batch` deadlines to `handle_many` in one transaction. A batch that fails, panics, or has a deadline taken over, cancelled, or locked by another transaction for about 60 ms after it ended commits nothing; each of its deadlines that the worker still holds then runs alone with `handle`, one after another, and commits, retries, fails or leaves on its own, and the others are not run again | The group commits with a delete that names the lease of every deadline in it and skips rows that another transaction holds, tried again a few times within about 60 ms for a lock as short as the claim of another worker, so the batch waits for no caller; any failure rolls it back before the lease of each deadline is read again | `tests/deadline.rs`: `a_running_worker_hands_deadlines_to_handle_many_in_batches_of_at_most_its_batch`, `a_failed_batch_is_rolled_back_and_each_of_its_deadlines_runs_alone`, `a_batch_whose_handle_many_panicked_is_rolled_back_and_each_of_its_deadlines_runs_alone`, `a_deadline_that_leaves_its_batch_is_left_alone_and_the_rest_complete`, `a_deadline_cancelled_while_its_batch_ran_does_not_run_again_and_the_rest_run_alone`, `the_deadlines_of_a_failed_batch_run_alone_one_after_another`, `a_batch_whose_deadline_is_locked_for_a_moment_commits_without_running_again` |
| A caller that cancels deadlines of a running batch in its own transaction meets no deadlock with the batch | The delete of the batch skips rows that another transaction holds | `tests/deadline.rs`: `a_batch_does_not_wait_for_a_deadline_a_caller_holds_so_the_caller_meets_no_deadlock` |
| A sleeping deadline worker checks again on a local wake or a notification it receives, including after reconnect. The database still decides what is due | `DeadlineWorker::wake` and `deadline::wake_on_notify` interrupt an idle wait. Polling continues without a wake | `tests/deadline.rs`: `a_local_wake_interrupts_the_wait_for_a_later_deadline`, `a_deadline_notify_wakes_a_sleeping_worker_after_reconnect`, `a_missed_wake_leaves_the_deadline_for_the_next_poll` |
| A running worker that saw a deadline not yet due wakes at its due time, not at its next poll | The statement that takes deadlines also reads the next due time, with the same `now()` | `tests/deadline.rs`: `a_running_worker_wakes_at_the_due_time_it_saw_and_not_at_its_next_poll` |
| A deadline runs after every process restarted, and a deadline whose worker died while it ran is taken over when the lease ends | The row and its lease | `tests/deadline.rs`: `a_deadline_runs_after_every_process_restarted`, `a_deadline_whose_worker_died_while_running_it_is_taken_over_after_the_lease` |
| With `WorkerConfig::extend_up_to`, a deadline whose handler runs longer than the lease stays with its worker while an extension succeeds within each lease, alone or in a batch. The worker extends only the deadlines it is still working on, and stops so that a handler that hangs loses its deadline. An extension that fails or comes too late weakens nothing: another worker takes the deadline and the first is rolled back | One statement every third of the lease names the lease token and skips rows that another transaction holds, so it waits for no caller. It counts its extensions | `tests/deadline_lease.rs`: `a_handler_that_runs_longer_than_its_lease_keeps_its_deadline_and_commits_once`, `a_batch_that_runs_longer_than_its_lease_is_extended_whole_in_one_statement`, `a_deadline_whose_end_failed_is_no_longer_extended_while_its_neighbour_runs`, `a_handler_that_hangs_gives_its_deadline_up_after_extend_up_to_and_is_fenced`, `a_worker_that_died_no_longer_extends_and_its_deadline_is_taken_over_after_the_lease`, `an_extension_skips_a_deadline_a_caller_is_cancelling_and_extends_the_others`, `a_worker_that_lost_a_deadline_does_not_extend_the_lease_of_the_worker_that_took_it`, `a_handler_that_computes_and_yields_only_when_its_budget_is_spent_is_extended`, `an_extension_that_waits_for_a_locked_table_holds_one_connection_however_long_it_waits`, `a_worker_without_a_free_connection_extends_nothing_and_is_fenced` |
| A worker that finishes after another took its deadline over is rolled back, with every write of its handler on the connection it received. It answers `Outcome::Fenced` | The handler and the delete of the deadline share one transaction, and the delete names the lease token | `tests/deadline.rs`: `a_worker_that_finishes_after_its_lease_was_taken_over_is_rejected_and_rolled_back` |
| A deadline cancelled while its handler runs leaves no effect of that handler | The same transaction and token | `tests/deadline.rs`: `a_deadline_cancelled_while_its_handler_runs_leaves_no_effect` |
| A handler that fails is tried again after a delay that doubles up to a ceiling. The attempts are counted in the row, across restarts. After `WorkerConfig::max_attempts` the deadline is marked failed, does not run again by itself, and `failed` lists it with its last error | `attempts`, `due_at` and `failed_at` in the row | `tests/deadline.rs`: `a_failing_deadline_is_retried_with_growing_delays_across_restarts_until_it_is_failed` |
| A worker that dies during an attempt uses that attempt. A deadline whose last attempt died is marked failed without running again | The attempt is counted when the deadline is taken | `tests/deadline.rs`: `a_deadline_whose_last_attempt_died_is_failed_without_running_again` |
| A worker leaves a deadline of a kind it does not know to a worker that knows it | `DeadlineHandler::kinds` | `tests/deadline.rs`: `a_worker_leaves_deadlines_of_unknown_kinds_to_a_newer_worker` |
| A handler that returns `Leave` is rolled back, gets its attempt back, and the deadline is due again after `Backoff::first` | The `Leave` error | `tests/deadline.rs`: `a_deadline_its_handler_leaves_waits_for_another_worker_without_using_an_attempt` |
| A handler that panics inside `DeadlineWorker::run` does not end the worker. The panic is counted in `DeadlineWorker::panics`, the transaction of the handler is rolled back, and the deadline is retried like one whose handler failed: its lease is given back at once, the attempt counts toward `max_attempts`, the delay grows and `last_error` says `panicked: ` with the message of the panic. The worker runs the next deadline meanwhile | `Panics::caught` around `DeadlineHandler::handle`, and unwinding | `tests/deadline.rs`: `a_handler_that_panics_is_retried_like_one_that_failed_and_the_worker_goes_on` |
| `overdue` counts the failed deadlines and measures how long ago the oldest deadline that can still run was first due. A retry does not make it younger. A row written before `first_due_at` existed counts from `due_at` | `failed_at`, `first_due_at` and `due_at`, by the database clock | `tests/deadline.rs`: `overdue_counts_the_failed_deadlines_and_measures_the_oldest_that_is_due`, `a_deadline_that_keeps_failing_is_overdue_since_it_was_first_due_however_often_it_is_retried`, `a_deadline_written_before_its_first_due_time_was_kept_is_overdue_since_its_due_time` |
| `run_again` makes a failed deadline due at once with all its attempts, in the caller's transaction, and returns whether the deadline was failed. A deadline that did not fail or is gone is left as it is, so of two calls only the first changes it. `late` lists a failed deadline whatever its age | `failed_at`, `attempts` and `due_at` in the row | `tests/deadline.rs`: `a_failed_deadline_that_is_run_again_is_due_at_once_with_all_its_attempts` |
| `late` lists the deadlines first due longer ago than an age, the one due first at the head and no more than a limit, each with its attempts, its last error, the time since it was first due and whether it is failed | The same columns | `tests/deadline.rs`: `late_lists_the_deadlines_first_due_longer_ago_than_an_age_oldest_first_and_no_more_than_the_limit` |

## Sagas

| Guarantee | Relies on | Test |
| --- | --- | --- |
| A step stores its state, its effects, its commands, its deadline and the record of its message in one transaction | Your transaction, which `deliver` writes everything on | `tests/saga.rs`: `a_message_that_starts_a_saga_stores_its_state_effect_command_and_deadline_together` |
| Cancelling a delivery during an effect or while changing a deadline, ignoring a step error or catching a panic cannot commit a partial step, even if the caller commits the outer transaction | A savepoint around the inbox record and all writes on the supplied connection | `tests/saga.rs`: `a_dropped_step_leaves_no_partial_writes_when_the_caller_commits`, `a_cancelled_update_waiting_to_delete_a_deadline_leaves_the_old_step_intact`, `an_ignored_step_error_does_not_consume_the_message`. `tests/saga_failpoints.rs`: `a_caught_panic_rolls_back_only_the_step_at_every_fail_point` |
| A worker that dies before the commit leaves nothing, at any of the four fail points of a step, and the next delivery of the message applies the step once | The same transaction | `tests/saga_failpoints.rs`: `a_step_whose_worker_dies_at_any_point_leaves_nothing_and_the_redelivery_applies_it_once`. `tests/saga.rs`: `a_worker_that_dies_before_its_commit_leaves_nothing_and_the_redelivery_applies_from_the_start` |
| A deadline whose worker dies at any fail point of its step ends the saga once, at the next worker | The lease of the deadline | `tests/saga_failpoints.rs`: `a_deadline_whose_worker_dies_at_any_point_of_its_step_ends_the_saga_once_at_the_next_worker` |
| Two messages for one instance at two workers at once apply one after the other, and two messages that both start an instance start it once | `SELECT ... FOR UPDATE` on the row of the instance, and its primary key | `tests/saga.rs`: `two_messages_for_one_saga_at_two_workers_at_once_apply_one_after_the_other`, `two_messages_that_start_one_saga_at_once_start_it_once` |
| A message id that a saga of this kind received before answers `Delivery::Duplicate` and changes nothing: delivered twice, while the first is handled, after a restart, and for another instance of the same kind. Another kind of saga keeps its own records | The inbox, with one consumer name for each `Saga::KIND` | `tests/saga.rs`: `a_message_delivered_twice_is_applied_once`, `a_repeat_that_arrives_while_the_first_is_handled_is_a_duplicate_once_the_first_commits`, `a_message_redelivered_after_its_step_committed_is_a_duplicate_after_a_restart`, `one_message_for_two_kinds_of_saga_is_applied_by_each_once`, `a_message_id_is_one_message_for_every_instance_of_a_kind` |
| An instance has at most one deadline. A step that sets another cancels the one before, and the end cancels the last | The step cancels and schedules in its transaction | `tests/saga.rs`: `a_step_that_sets_another_deadline_cancels_the_one_before_and_the_end_cancels_the_last` |
| A deadline reaches its instance after every process restarted | The row in `outlast_deadline` | `tests/saga.rs`: `a_deadline_reaches_its_saga_after_every_process_restarted` |
| When a deadline and a message meet, one takes its step first and the other sees the result. A deadline that fires while a message ends the instance is fenced and changes nothing, and one that reaches an ended instance runs no `timeout` and no effect | The row lock of the instance, its `ended_at`, and the lease token of the deadline | `tests/saga.rs`: `a_message_that_arrives_while_the_deadline_runs_finds_the_saga_ended_by_it`, `a_deadline_that_fires_while_a_message_ends_the_saga_is_fenced_and_changes_nothing`, `a_deadline_that_reaches_an_instance_after_it_ended_performs_nothing` |
| A message for an instance that never started, or that has ended, is recorded and dropped, also one that would start it | The row of the ended instance is kept | `tests/saga.rs`: `a_message_for_a_saga_that_never_started_is_dropped`, `a_message_for_an_ended_saga_is_dropped_even_one_that_would_start_it` |
| An instance in a state this version cannot read is left untouched, and its deadline keeps its attempts. A worker leaves the instances and deadlines of a saga it does not know | `Error::UnknownState`, `Leave`, and the kind of the deadline | `tests/saga.rs`: `an_old_worker_leaves_a_saga_in_a_state_it_cannot_read_to_a_newer_worker`, `an_old_worker_leaves_sagas_and_deadlines_of_a_kind_it_does_not_know` |
| `forget_ended` deletes the instances that ended before an age with the records of their messages, and keeps an instance that still runs however old it is. A failure of either delete leaves both sets unchanged | One statement with independent limits and ages measured by the database | `tests/saga.rs`: `a_failed_cleanup_keeps_the_ended_saga_and_its_receipts`, `forget_ended_deletes_the_instances_that_ended_before_the_age_with_their_messages`, `forget_ended_keeps_an_instance_that_still_runs_however_old_it_is`, `a_message_for_a_forgotten_instance_that_cannot_start_one_changes_nothing` |
| A saga with two steps compensates the first when the second is refused or does not answer in time | Everything above | `examples/trip.rs`: `a_charged_card_books_the_trip_and_a_declined_card_releases_the_seat`. `tests/saga_booking.rs`: `an_order_whose_payment_is_declined_releases_its_stock_and_is_cancelled`, `an_order_whose_payment_never_answers_releases_its_stock_at_the_deadline` |

## Events

| Guarantee | Relies on | Test |
| --- | --- | --- |
| An append commits and rolls back with your transaction | Your transaction | `tests/events.rs`: `an_append_rolls_back_with_the_transaction_of_the_caller` |
| An append writes all of its events or none. A batch refused because another transaction committed one of its event ids while it waited writes none of them, and the caller's other writes commit. A batch that waited for one that rolled back is written whole | One insert for the events of a batch, without `ON CONFLICT`, under a savepoint that is rolled back to on a unique violation | `tests/events.rs`: `a_batch_refused_for_an_event_another_transaction_committed_writes_none_of_its_events`, `a_batch_that_waited_for_a_shared_event_that_rolled_back_is_written_whole` |
| An append without an expectation that lost its place to another append reads again and goes after it, and a batch leaves no savepoint behind | A unique violation of the insert of a batch, or a skipped insert of one event. The savepoint is rolled back to and released before the next read | `tests/events.rs`: `a_batch_without_an_expectation_that_lost_its_place_goes_after_and_leaves_no_savepoint`, `one_event_without_an_expectation_that_lost_its_place_goes_after` |
| `Recorded::recorded_at` is the time that the database stored, to the microsecond, also before 1970 | The query reads it as whole microseconds since 1970 | `tests/events.rs`: `an_event_keeps_its_id_its_metadata_and_the_time_of_the_database`, `an_event_recorded_before_1970_keeps_its_time` |
| An append of one event takes one statement, and of several three. Without a transaction an append of several events takes two statements and no savepoint, is written, and one refused writes none of its events | The read of the stream and the insert are one statement. No savepoint for one event, nor without a transaction block, as the server answers, where the one statement of the batch is all or nothing on its own | `tests/events.rs`: `an_append_of_one_event_takes_one_statement_and_of_several_three`, `an_append_of_several_events_without_a_transaction_takes_two_statements`, `an_append_of_several_events_without_a_transaction_is_written`, `a_batch_refused_without_a_transaction_writes_none_of_its_events` |
| In a transaction begun with a `BEGIN` statement outside sqlx, a batch that lost its place goes after, a conflict leaves the transaction usable, and no savepoint stays | The append asks the server whether a transaction block is open and takes the savepoint there | `tests/events.rs`: `a_batch_in_a_transaction_begun_outside_sqlx_that_lost_its_place_goes_after_and_leaves_it_usable` |
| A batch whose append was dropped while it waited leaves no event of the batch and no gap when the caller commits anyway | The insert of a batch has no `ON CONFLICT` clause, so it fails whole and aborts the transaction, and a commit rolls it back | `tests/events.rs`: `a_batch_whose_append_was_dropped_while_it_waited_leaves_no_gap_when_the_caller_commits` |
| A batch whose append was dropped after its insert and before the release of its savepoint is whole when the caller commits | The batch is one insert, so the transaction holds all of it or none of it at every statement boundary | `tests/events.rs`: `a_batch_whose_append_was_dropped_after_its_insert_is_whole_when_the_caller_commits` |
| In a `REPEATABLE READ` transaction a batch that lost its place answers the unique violation after one more try, and the transaction stays usable | After each rollback to the savepoint the append reads the stream, and it answers when a read sees what the read after the try before saw | `tests/events.rs`: `a_batch_in_a_repeatable_read_transaction_that_lost_its_place_answers_the_database_error` |
| In a `SERIALIZABLE` transaction a batch that lost its place to another serializable transaction answers the serialization failure, the transaction stays usable, and its other writes commit | The append rolls back to its savepoint on any failure of the insert of a batch | `tests/events.rs`: `a_batch_in_a_serializable_transaction_that_lost_its_place_to_another_leaves_the_transaction_usable` |
| An append at a version the stream is not at is a conflict and writes nothing, and the transaction stays usable | The statement inserts only where the version it read is the one expected, so no statement fails | `tests/events.rs`: `an_append_at_a_version_the_stream_is_not_at_is_a_conflict_and_writes_nothing`, `a_conflict_leaves_the_transaction_of_the_caller_usable` |
| Of two appends at the same version at the same time one commits. The other waits, gets a conflict when the first commits, and is written when the first rolls back | The unique constraint on the stream and the version | `tests/events.rs`: `of_two_appends_at_the_same_version_at_the_same_time_one_commits`, `an_append_that_waited_for_one_that_rolled_back_is_written` |
| The same events appended again are a repeat and are stored once. An event id that another append used is refused | The unique constraint on the event id | `tests/events.rs`: `the_same_events_appended_again_are_a_repeat_and_are_stored_once`, `an_event_id_that_another_append_used_is_refused` |
| `read_stream` returns the events of a stream in the order they were appended | The version, from 1 without a gap | `tests/events.rs`: `events_are_read_back_in_the_order_they_were_appended`, `an_append_without_an_expectation_goes_after_whatever_is_there` |
| A reader that follows `read_all` in pages sees each committed event once and each stream in order. It does not pass a transaction that is still open | `pg_snapshot_xmin(pg_current_snapshot())` and the transaction number stored with each event | `tests/events.rs`: `reading_everything_in_pages_sees_each_event_once_and_each_stream_in_order`, `reading_everything_does_not_pass_a_transaction_that_is_still_open`, `the_events_of_a_transaction_are_read_together_in_the_order_the_transactions_began`, `an_append_from_a_transaction_older_than_the_last_event_of_the_stream_goes_after_it`, `many_writers_in_many_processes_leave_one_stream_whole_and_read_all_passes_none_of_their_events` |
| `load` folds a state from the events of its stream and answers the version to append at | `read_stream` | `tests/events.rs`: `a_state_is_folded_from_the_events_of_its_stream` |
| An event keeps its id, its metadata and the time of the database | The row | `tests/events.rs`: `an_event_keeps_its_id_its_metadata_and_the_time_of_the_database` |

## Projection

| Guarantee | Relies on | Test |
| --- | --- | --- |
| Every event is applied once, in the order of `read_all`, and the position moves with the rows | The position is updated in the transaction of the handler | `tests/projection.rs`: `every_event_is_applied_once_in_batches_and_the_position_follows` |
| A runner that starts after another stopped goes on from the stored position | The row of the projection | `tests/projection.rs`: `a_runner_that_starts_after_another_stopped_goes_on_from_its_position_and_applies_no_event_twice` |
| Two runners do not run one projection together, and the second takes over when the first gives it up | The lease token and its end, by the database clock | `tests/projection.rs`: `a_second_runner_does_nothing_while_the_first_holds_the_projection_and_takes_over_when_it_is_given_up` |
| A runner whose lease ended in the middle of an event is rolled back, and the runner that took over applies the event once | The update of the position names the lease token | `tests/projection.rs`: `a_runner_whose_lease_ended_in_the_middle_of_an_event_is_rolled_back_and_the_one_that_took_over_applies_it_once`, `the_runner_that_took_over_waits_for_the_rows_a_late_handler_still_holds_and_the_event_is_applied_once` |
| An event the handler refuses stops the projection at that event. The failure is counted and recorded, and nothing after it is applied until the handler takes it | The position does not move without a commit of the handler | `tests/projection.rs`: `an_event_the_handler_refuses_stops_the_projection_there_is_counted_and_is_applied_when_the_handler_takes_it` |
| A projection under a new name is built from the first event into the same rows while the old one serves, and `status` tells when it has caught up | Each name has its own position | `tests/projection.rs`: `a_projection_under_a_new_name_is_rebuilt_from_the_first_event_into_the_same_rows_while_the_old_one_serves` |
| `run` follows new events, outlives a panic of the handler, which counts as a failure, and gives the projection up on shutdown | The worker loop | `tests/projection.rs`: `a_running_runner_follows_new_events_outlives_a_panic_of_its_handler_and_gives_the_projection_up_on_shutdown` |
| With `RunnerConfig::together` the events of one read are applied in one transaction and the position moves once | One transaction for the handler and the position | `tests/projection.rs`: `the_events_of_one_read_are_applied_in_one_transaction_when_the_runner_takes_them_together` |
| An event refused in a read taken together rolls the read back, and the projection stops at the first event of that read | The same transaction | `tests/projection.rs`: `an_event_refused_in_a_read_taken_together_rolls_the_read_back_and_stops_at_its_first_event` |
| Every stream belongs to one part of a projection, and its part never changes | A hash of the kind and the id of the stream, FNV-1a with a final mix, that the test pins | `tests/projection.rs`: `every_stream_belongs_to_one_part_and_the_part_of_a_stream_never_changes` |
| The parts of a projection apply each event once between them, and the events of a stream in order | Each part reads `read_all` and has its own position | `tests/projection.rs`: `the_parts_of_a_projection_apply_each_event_once_between_them_and_the_events_of_a_stream_in_order` |
| A part whose runner stopped is taken over by another runner, which goes on from its position | The lease of the part | `tests/projection.rs`: `a_part_whose_runner_stopped_is_taken_over_by_another_runner_which_goes_on_from_its_position` |
| A part passes the events of other parts without a transaction for each | The position moves past them in the transaction of the next event it applies, or in one statement at the end of the read | `tests/projection.rs`: `a_part_passes_the_events_of_other_parts_without_a_transaction_for_each` |

## The statements a call sends

At most this many statements reach the server for a call in your transaction, counted by the server with `pg_stat_statements`. Your own `BEGIN` and `COMMIT` are not in the numbers, and neither is what your effects send.

| Guarantee | Relies on | Test |
| --- | --- | --- |
| One statement for `outbox::publish`, `outbox::cancel`, `inbox::receive`, `inbox::forget`, `deadline::schedule`, `deadline::run_again`, `deadline::cancel` and `projection::remove` | Each is one statement | `tests/statements.rs`: `each_call_of_the_outbox_the_inbox_and_deadlines_sends_one_statement` |
| `saga::deliver_owned` returns the open transaction on success. Errors and cancellation roll back the supplied scope, including earlier writes in it | The step owns the transaction until it returns. The caller still decides whether to commit | `tests/saga.rs`: `an_owned_delivery_returns_the_transaction_only_on_success`, `a_failed_owned_delivery_rolls_back_only_the_scope_it_received` |
| `saga::deliver` sends five statements to start an instance and four to handle a message, plus each effect's statements and one for each command, deadline set or pending deadline cancelled. Subtract one when the step sends commands, stays open and leaves the deadline setting alone. A repeat or ended instance takes three, a missing instance that stays missing takes four. Losing a concurrent start adds two. `saga::forget_ended` takes one | `deliver_owned` saves two statements on success by omitting the savepoint and its release. The last command can share the state update and takes the same key lock as a publisher. Both cleanup deletes share one statement | `tests/statements.rs`: `a_step_of_a_saga_uses_a_savepoint_and_forget_ended_is_one_statement`, `a_saga_command_waits_for_a_publisher_before_taking_its_position` |
| `events::append` sends one statement for one event and three for several. An append that lost its place to another one sends more | A savepoint around the insert of a batch | `tests/statements.rs`: `the_server_receives_one_statement_for_an_append_of_one_event_and_three_for_several` |

## The worker loop

| Guarantee | Relies on | Test |
| --- | --- | --- |
| The delay of `Backoff` doubles after each attempt up to its ceiling | Nothing | `src/worker.rs`: `the_delay_doubles_after_each_attempt_up_to_its_ceiling` |
| The worker loop calls the step again without a pause while there is work, and returns when the shutdown future completes | `tokio` | `src/worker/run.rs`: `the_loop_works_without_pause_while_there_is_work_and_stops_on_shutdown` |
| A step that has started finishes when the shutdown comes in its middle | The loop looks at the shutdown only between two steps | `src/worker/run.rs`: `a_step_that_has_started_finishes_when_the_shutdown_comes_in_its_middle` |
| A step of the worker loop that panics, while it is made or while it runs, is counted, and the loop calls the step again after the poll interval | `Panics::caught`, and unwinding | `src/worker/run.rs`: `a_step_that_panics_is_counted_and_called_again_after_the_poll_interval` |
| `Panics::caught` returns a panic as the error `Panicked` with the message of the panic, and every clone of a `Panics` reads the same count | `std::panic::catch_unwind` around each poll of the future | `src/worker/run.rs`: `a_caught_panic_is_an_error_with_its_message_and_every_clone_counts_it` |

## Two releases on one database

While you deploy, the workers of two releases run on the same tables. The tests run the last release on crates.io beside the current code. They also check the migration prefix and the same-key publish lock with 0.7.3. Takeover, projection resume and saga handoff run in both directions with each release. A 0.7.3 dispatcher also checks the extended lease before the last release takes over.

| Guarantee | Relies on | Test |
| --- | --- | --- |
| Dispatchers of the last release and of this one that share an outbox send each message once and the messages of a key in order, while each send finishes within its lease | Both claim with the same columns and the same lease | `tests/releases.rs`: `dispatchers_of_two_releases_send_each_message_once_and_in_order_per_key`, `the_last_release_respects_an_extended_lease_and_recovers_after_the_sender_stops` |
| A publish of one release waits for the open publish of the other on the same key | Both take the same advisory lock for a key | `tests/releases.rs`: `a_publish_waits_for_the_open_publish_of_its_key` |
| Workers of both releases run each due deadline once, while each run finishes within its lease | The same as for the outbox | `tests/releases.rs`: `workers_of_two_releases_run_each_deadline_once` |
| A message, a deadline or a projection whose lease ended in one release is taken over by the other, and the late worker is fenced. The late work of a deadline and of a projection is rolled back | The lease token, which both releases check | `tests/releases.rs`: `a_message_is_taken_over_and_the_late_dispatcher_is_fenced`, `a_deadline_is_taken_over_and_the_late_worker_is_rolled_back`, `a_projection_is_taken_over_and_the_late_runner_is_rolled_back` |
| A projection goes on in one release from the position the other left, and applies no event twice | The row in `outlast_projection` | `tests/releases.rs`: `a_projection_goes_on_from_where_the_other_release_left_it` |
| A saga that one release started takes its next message, drops a repeat and runs its deadline in the other | Both store its deadlines and its inbox records under the same name | `tests/releases.rs`: `a_saga_that_one_release_started_goes_on_in_the_other` |
| The migrations of the last release are the first ones of this release, with the same part, name and SQL | Nothing | `tests/releases.rs`: `the_migrations_of_the_last_release_are_the_first_of_the_current_ones` |
| Rows written when only the first migration of each part was applied are read and worked on after the others | A later migration only adds | `tests/releases.rs`: `rows_written_before_the_later_migrations_are_read_after_them` |

## The names outlast stores and sends

A new release keeps these names, because rows, open transactions and the workers of another release use them.

| Name | What it is | Test |
| --- | --- | --- |
| `durably-saga:<kind>` | The consumer in `outlast_inbox` and the kind in `outlast_deadline` of a saga, with its `KIND`. It is the name that 0.1.0 gave them. Give no consumer and no kind of deadline of yours a name that begins with `durably-saga:` | `tests/saga.rs`: `a_message_that_starts_a_saga_stores_its_state_effect_command_and_deadline_together`, `a_message_that_durably_0_1_0_recorded_for_a_saga_is_a_duplicate_and_a_deadline_it_stored_runs` |
| `outlast_outbox:<key>` | The text whose `hashtextextended`, with the seed 0, is the advisory lock that `publish` holds for a key until its transaction ends | `tests/documents.rs`: `an_open_publish_holds_the_documented_lock_of_its_key` |
| `outlast_deadline` | The channel of `deadline::Notifier` and `deadline::wake_on_notify`, named by `deadline::CHANNEL`, with an empty payload | `tests/documents.rs`: `a_deadline_notifier_sends_an_empty_payload_on_the_documented_channel`. `tests/deadline.rs`: `a_deadline_notify_wakes_a_sleeping_worker_after_reconnect` |
| `outlast_outbox` | The channel that `Notifier` notifies, with an empty payload, and `wake_on_notify` listens on. It is `outbox::CHANNEL` | `tests/documents.rs`: `a_notifier_notifies_the_documented_channel_and_wake_on_notify_listens_there` |
| `<name>/<index>-of-<parts>` | The name in `outlast_projection` of a part of a projection or of a relay, with an index from 0 | `tests/documents.rs`: `the_parts_of_a_projection_keep_their_documented_names` |

The part that a stream belongs to does not change either: `tests/projection.rs`: `every_stream_belongs_to_one_part_and_the_part_of_a_stream_never_changes`.

The columns of each table are under "The table" on the page of its part. `tests/documents.rs`: `each_page_lists_the_columns_that_the_migrations_create_with_their_types` compares them with the migrations.

## How long rows are kept

| Table | A row goes when | Until then |
| --- | --- | --- |
| `outlast_outbox` | A send returned `Ok`. The dispatcher deletes it | It stays, however often it failed |
| `outlast_deadline` | Its handler completed, or you called `cancel` | It stays. A failed deadline stays until you `cancel` it |
| `outlast_inbox` | You call `forget` with an age | It stays. Nothing deletes a record on its own |
| `outlast_saga` | You call `forget_ended` with an age, and the instance has ended | It stays. An instance that has not ended is never deleted |
| `outlast_event` | Never | outlast never changes and never deletes an event |

The age you give `forget` and `forget_ended` must be longer than the time in which a message can still be repeated, and for a saga longer than its longest run plus that time.

## Where what did not get through is seen

No module drops work without a trace, and no module has a metric of its own. Each leaves a row and gives you a call to read it, which you serve as a metric. The panics a worker outlived are the one number that is kept in the process and not in a row.

| What stopped | What is left | How you read it |
| --- | --- | --- |
| A message that is not sent | Its row in `outlast_outbox`, with `attempts` and `last_error` | `outlast::outbox::waiting`: the count and the age of the oldest. `outlast::outbox::late` lists them. A `WARN` for each failed send |
| A deadline that used its attempts | Its row in `outlast_deadline`, with `failed_at` and `last_error` | `outlast::deadline::failed` lists them, `overdue` counts them. An `ERROR` when it fails for good |
| A deadline that is late, because no worker ran it or because it keeps failing | Its row, with `first_due_at` in the past, `attempts` and `last_error` | `outlast::deadline::overdue`: how long ago the oldest that can still run was first due. `outlast::deadline::late` lists them |
| An instance that waits and has no deadline, or whose deadline failed | Its row in `outlast_saga`, with `ended_at` empty | The query in [The table of the saga docs](docs/saga.md#the-table) |
| An instance in a state this version cannot read | Its row, untouched | `deliver` returns `Error::UnknownState` to your consumer |
| A worker step that failed, such as a query against a database that is down | Nothing changed | A `WARN` from the worker loop, and the step runs again after the poll interval |
| A transport, a handler or a step that panicked inside `run` | The row, with `attempts` and, for a transport or a handler, `last_error` that begins with `panicked: ` | `Dispatcher::panics` and `DeadlineWorker::panics`: the count since the process started. An `ERROR` for each panic |

Serve these as metrics and alert when a count or an age grows. Give a person the two `late` lists, so they can run a failed deadline again with `outlast::deadline::run_again` or drop a message with `outlast::outbox::cancel`. Neither call records who made it or why: record that in your application. `WorkerConfig::max_attempts` decides when a deadline fails. It is 5 when you change nothing.

## The fault tests

The tests that name where a process dies are the evidence for "at least once" and "one transaction". With the feature `failpoints` a dispatcher or a step stops at a named place, the test lets another process go on, and checks what is left. The names of the fail points are in the docs of [the outbox](docs/outbox.md#fail-points) and [the sagas](docs/saga.md#fail-points).

| Test file | What dies | What it checks |
| --- | --- | --- |
| `tests/outbox_failpoints.rs` | A dispatcher, before it takes a message, before and after the send, after the delete, and before and after it stores a retry | The message is never lost, and it is sent at most twice |
| `tests/saga_failpoints.rs` | The worker of a step that a message or a deadline started, before the step, after its effects, after its commands and after the step, each before the commit | The step left nothing, and the next delivery applies it once |

Docker must be running, because each test starts PostgreSQL with Testcontainers. From the root of the repository:

```
cargo test --locked --manifest-path outlast/Cargo.toml --features failpoints --test outbox_failpoints
cargo test --locked --manifest-path outlast/Cargo.toml --features failpoints --test saga_failpoints
```

`cargo test --workspace --all-features` runs them with every other test of the workspace.

## Versions

| What | Version | Where it is set |
| --- | --- | --- |
| Rust, the minimum | 1.94, on which the `msrv` job runs every test | `rust-version` in the workspace `Cargo.toml` |
| Rust, the tests | 1.100.0 | `rust-toolchain.toml` |
| sqlx | 0.9.1, with the `postgres` and `runtime-tokio` features | `Cargo.toml` and `Cargo.lock` |
| tokio | 1.54.2 | `Cargo.lock` |
| PostgreSQL | 18.7, the image `postgres:18.7-alpine3.24`, unless `OUTLAST_POSTGRES` names another tag | `outlast-testkit/src/lib.rs` |
| PostgreSQL in CI | 15.20, 16.16, 17.12 and 19.0 in the `postgres` job, 18.7 in the `test` job, each image pinned by digest | `.github/workflows/ci.yml` |
| fail-parallel, only with the feature `failpoints` | 0.6.0 | `Cargo.lock` |

outlast supports PostgreSQL 15 or newer, the major versions that the PostgreSQL project still supports, and the tests run on no other version. The `events` module calls `pg_current_xact_id` and `pg_current_snapshot`, which PostgreSQL has from version 13, but 13 and 14 are not tested.
