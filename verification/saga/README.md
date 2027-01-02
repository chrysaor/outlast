# A model of saga steps and timeouts

`SagaRun.tla` is a TLA+ model of how `saga::deliver` and `saga::Timeouts`, run by a `DeadlineWorker`, move one instance of a saga in `outlast/src/saga.rs`. TLC checks it over every order of events within its bounds. It does not run SQL or Rust: the tests in `outlast/tests/saga.rs`, `outlast/tests/saga_failpoints.rs` and `outlast/tests/saga_booking.rs` check the same behavior against PostgreSQL, and a change to the code needs a change here only when it changes a row of the table below.

## Run it

Java 11 or newer, and `tla2tools.jar` from the [releases of the TLA+ tools](https://github.com/tlaplus/tlaplus/releases):

```
TLA2TOOLS=/path/to/tla2tools.jar verification/saga/check.sh
```

It runs 10 configurations in about 5 s and fails when one ends otherwise than expected. It is not part of `make verify` or CI.

## Bounds

One instance, one or two callers that deliver one or two messages, each at most a few times, one or two deadline workers, two or three deadlines, and a few claims of a deadline. `Expiry` turns on leases of deadlines that end. A step chooses what any saga could: keep the deadline, set a new one, clear it, or end the instance, so the model covers every `Saga` and not one. `Bug` names a fault put into the model on purpose, to show that a property can fail.

## How the model maps to the code

| Model | Code |
| --- | --- |
| `Deliver` | `deliver_step` calls `receive` to record the message id, which waits for another transaction that holds the same id and finds it received after that one commits, then `lock`, `SELECT ... FOR UPDATE` of the instance, or `claim`, the insert of a new one, which waits for a transaction that inserts the same instance |
| `Handle`, `Start` | `apply` and the commit of the caller's transaction: the effects, the commands, the deadline that the step cancels or schedules, and the new state, in one transaction |
| `Dropped` | `Delivery::Ended` and `Delivery::NotStarted`: the message id is recorded and nothing else changes |
| `Rollback` | The caller rolls back its transaction, or the savepoint around `deliver_step` discards the unfinished step after an error, cancellation or panic |
| `Claim` | `deadline_claim.sql`: a deadline whose lease is free or ended gets a new token |
| `Lock` | `Timeouts::handle` in the transaction of `DeadlineWorker::finish`: `lock` of the instance |
| `Fire` | `apply` with the firing deadline, then `DELETE FROM outlast_deadline WHERE id = $1 AND lease_token = $2` in the same transaction, and the commit when it deleted one row. The deadline that fires is not kept by a step that keeps the deadline (`pending`) |
| `Fenced` | That delete deletes nothing: the deadline was cancelled or claimed again, and the transaction rolls back (`Outcome::Fenced`) |
| `Stop` | A worker stops or fails between two statements: its transaction rolls back and the deadline waits for its lease |
| `Expire` | `lease_until <= now()` |

`Timeouts::handle` does not compare the deadline of the instance with the one that fires. It relies on the delete of the worker: a step that replaced or cleared the deadline deleted its row first, under the lock of the instance, so the delete of the worker finds nothing and its timeout rolls back. `bug-no-fence` shows what that delete prevents.

The model leaves out: the content of effects and commands (they commit with the step), retries, `Leave` and failed deadlines, `forget_ended`, a state this version cannot read, batches of deadlines (`handle_many`), and more than one instance (instances share nothing but the inbox of the kind).

## Properties

| Property | Meaning | Holds |
| --- | --- | --- |
| `NoLostUpdate` | Every step starts from the state the step before it stored | Always |
| `MessageOnce` | A message id moves the instance at most once | Always |
| `TimeoutOnce` | A deadline moves the instance at most once | Always |
| `TimeoutCurrent` | A timeout moves the instance only while the deadline that fires is its deadline | Always |
| `OneDeadline` | The deadlines in the table are exactly the one the instance names, or none | Always |
| `NothingAfterEnd` | No step moves an instance that has ended | Always |

## Configurations

| Name | Expected |
| --- | --- |
| messages, timeouts, takeover, both | No violation |
| ends | `NeverEnds` violated: an instance can end |
| bug-no-lock | `NoLostUpdate` violated: two steps that read the instance without its lock both store their state |
| bug-no-inbox | `MessageOnce` violated: a message delivered twice moves the instance twice |
| bug-no-fence | `TimeoutCurrent` violated: a worker that commits its timeout without the delete of its deadline moves the instance on a deadline that a message replaced |
| bug-no-cancel | `OneDeadline` violated: a step that sets or clears the deadline without cancelling the old one leaves it in the table |
| bug-keep-fired | `OneDeadline` violated: a timeout that keeps the deadline names the one it fired, which the worker deletes |
