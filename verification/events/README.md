# A model of read_all and the projection Runner

`EventsRun.tla` is a TLA+ model of how `events::append` stores the order of an event, how `events::read_all` reads past it, and how a projection `Runner` in `outlast/src/projection.rs` applies the events it read and moves its position. TLC checks it over every order of events within its bounds. It does not run SQL or Rust: the tests in `outlast/tests/events.rs` and `outlast/tests/projection.rs` check the same behavior against PostgreSQL, and a change to the code needs a change here only when it changes a row of the table below.

## Run it

Java 11 or newer, and `tla2tools.jar` from the [releases of the TLA+ tools](https://github.com/tlaplus/tlaplus/releases):

```
TLA2TOOLS=/path/to/tla2tools.jar verification/events/check.sh
```

It runs 10 configurations in about 10 s and fails when one ends otherwise than expected. It is not part of `make verify` or CI.

## Bounds

Two or three writing transactions over two streams, one or two appends of one event each, one or two runners of one projection, pages of one or two events. The configurations turn on leases that end (`Expiry`), a crash of a runner (`Crash`), and the order of a runner (`Together`). `Bug` names a fault put into the model on purpose, to show that a property can fail.

## How the model maps to the code

| Model | Code |
| --- | --- |
| `AppendTo` | `append_at` in `outlast/src/events.rs`: one statement that reads the stream and inserts. The transaction gets its number at its first append (`pg_current_xact_id()`), and the event stores the larger of that number and the `transaction_id` of the event before it in its stream (`GREATEST(head.transaction, head.own_transaction)`) |
| The guard of `AppendTo` on rows of another open transaction | The unique key on stream and version: an insert at a version that an open transaction holds waits for it, and tries again after its commit |
| `Commit`, `Abort` | The caller's transaction ends |
| `Xmin` | `pg_snapshot_xmin(pg_current_snapshot())`: the oldest number of a transaction that is still open, or the next number when none is |
| `Readable`, `Sorted`, `Read` | `READ_ALL`: committed events after the position, with a `transaction_id` below `Xmin`, by `(transaction_id, position)`, at most `Limit` |
| `Claim` | `Seat::claim`: the lease is taken when it is free, ended or held by the same token, and the position is read |
| `ApplyAll` | `Runner::all_at_once`: the handler and `Seat::advance` in one transaction; `advance` matches the token and the position read at the claim, and nothing is applied when it matches no row |
| `ApplyOne` | `Runner::one_by_one`: a transaction for each event, each with its own `advance` |
| `Expire` | `lease_until <= now()` |
| `CrashOf` | The process stops: its page is gone and its next runner has a new token |

The model leaves out: projections split in parts, a handler that fails (`Seat::stop`), `REPEATABLE READ` and `SERIALIZABLE` writers, the read of one stream, the time of a poll, and transactions that write no event, which only hold readers back.

## Properties

| Property | Meaning | Holds |
| --- | --- | --- |
| `AppliedOnce` | The committed effects of the projection hold each event once | Always |
| `StreamOrder` | They hold the events of a stream in the order of their versions | Always |
| `NoneSkipped` | Every committed event at or before the position of the projection is in them: no event commits later at a place the projection passed | Always |
| `OnlyCommitted` | They hold only events whose transaction committed | Always |

## Configurations

| Name | Expected |
| --- | --- |
| together, one-by-one, pages-of-one, takeover, takeover-one-by-one | No violation |
| drain | `NeverDrain` violated: every committed event can be applied |
| bug-own-xid | `StreamOrder` violated: an event that stores the number of its own transaction, when an older transaction appends after a newer one committed in the same stream, comes before the event it follows |
| bug-no-xmin | `NoneSkipped` violated: without the filter on `Xmin` a reader passes the event of a transaction that is still open |
| bug-naive | `NoneSkipped` violated: an order by the identity column alone, as a table of events written by hand, passes the event of a transaction that commits later. The hand-written SQL of `outlast-bench --bin parts` reads this way |
| bug-no-fence | `AppliedOnce` violated: an advance that checks neither the token nor the position applies a page twice after a takeover |
