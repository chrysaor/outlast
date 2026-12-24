# A model of the deadline worker

`DeadlineRun.tla` is a TLA+ model of how `DeadlineWorker` in `outlast/src/deadline.rs` claims, runs, retries, leaves and fails deadlines, alone or in batches, while callers cancel them. TLC checks it over every order of events within its bounds. It does not run SQL or Rust: the tests in `outlast/tests/deadline.rs` check the same behavior against PostgreSQL, and a change to the code needs a change here only when it changes a row of the table below.

## Run it

Java 11 or newer, and `tla2tools.jar` from the [releases of the TLA+ tools](https://github.com/tlaplus/tlaplus/releases):

```
TLA2TOOLS=/path/to/tla2tools.jar verification/deadline/check.sh
```

It runs 12 configurations in about 25 s and fails when one ends otherwise than expected. It is not part of `make verify` or CI.

## Bounds

One or two deadlines, one or two workers, batches of one or two, one or two attempts, and three to five claims in all. `Expiry` turns on leases that end before the worker is done; `Extension` lets a worker extend the lease of what it works on: `inTime` keeps that lease from ending, `late` lets it end first. `Cancel` turns on `cancel` by callers at any time. A handler may succeed, fail or return `Leave` at every attempt. `Bug` names a fault put into the model on purpose, to show that a property can fail.

## How the model maps to the code

| Model | Code |
| --- | --- |
| `Claim` | `deadline_claim.sql`: up to `concurrency * batch` due deadlines whose lease is free or ended, `FOR UPDATE SKIP LOCKED`, one new token for all, `attempts + 1`. `steps` then splits them into batches |
| `BatchCommits` | `run_together`: `handle_many` in one transaction, then the delete of every deadline of the batch that names the token, and the commit only when it deleted all of them |
| `BatchFails` | `run_together` rolls back after an error, a panic or a delete that missed one deadline, and the deadlines that still name the token run one at a time |
| `FailSpent` | `finish` of a claim past `max_attempts`: `fail` without running the handler |
| `Run`, `Commit` | `finish`: `handle` in a transaction, then `DELETE ... WHERE id = $1 AND lease_token = $2`, and the commit when it deleted one row; otherwise the rollback and `Outcome::Fenced` |
| `Retry` | `retry_or_fail`: a handler error makes the deadline due later, or failed at the last attempt, when the token still matches |
| `LeaveIt` | `leave`: the attempt is given back when the token still matches |
| `Crash` | The worker stops between two statements: its transaction rolls back and its deadlines wait for their lease |
| `CancelIt` | `cancel`: `DELETE FROM outlast_deadline WHERE id = $1`, which waits for the lock of a worker that deletes the same row |
| `Extend` | `extend`: one statement writes a new lease for the deadlines the worker is still working on that name its token, also when their lease ended and nobody took them |
| `Expire` | `lease_until <= now()` |

The model leaves out due times and backoff (any due deadline can be claimed at any time), `retry` of a failed deadline, the pauses of `run_together` before it gives up on a locked row, kinds, and the content of payloads.

## Properties

| Property | Meaning | Holds |
| --- | --- | --- |
| `HandledOnce` | The work of a handler commits at most once for a deadline | Always |
| `NothingAfterCancel` | The work of a handler does not commit for a deadline that a caller cancelled | Always |
| `RunsWithinAttempts` | A handler runs at most `max_attempts` times for a deadline | Always |
| `FailsOnlySpent` | A deadline is marked failed only after it used all its attempts | Always |
| `OneRunner` | No two workers work on one deadline at the same time | Only while each lease is extended in time |

## Configurations

| Name | Expected |
| --- | --- |
| one-by-one, batches, attempts | No violation |
| extended | No violation, `OneRunner` included |
| extended-late | No violation of the four properties that always hold |
| not-extended, extended-too-late | `OneRunner` violated: a lease ends while its worker works, and another worker runs the deadline too |
| settles | `NeverSettles` violated: every deadline can complete |
| bug-no-fence | `HandledOnce` violated: a worker that commits without the token-matched delete commits the work of a deadline that another worker took over after its lease ended |
| bug-no-fence-cancel | `NothingAfterCancel` violated: the same worker commits the work of a deadline that was cancelled |
| bug-batch-partial | `NothingAfterCancel` violated: a batch that commits when its delete missed one deadline commits the work of a deadline that was cancelled |
| bug-no-attempts | `RunsWithinAttempts` violated: a worker that runs a claim past `max_attempts` runs the handler once too often |
