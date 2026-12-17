# A model of Dispatcher::run

`OutboxRun.tla` is a TLA+ model of the batched path of `Dispatcher::run` in `outlast/src/outbox.rs`: the round that stores the results of finished sends and claims the next messages in one transaction, the sends that finish while a round is stored, and shutdown. TLC checks it over every order of events within its bounds. It does not run SQL or Rust: the tests in `outlast/tests/outbox.rs` check the same behavior against PostgreSQL, and a change to the code needs a change here only when it changes a row of the table below.

## Run it

Java 11 or newer, and `tla2tools.jar` from the [releases of the TLA+ tools](https://github.com/tlaplus/tlaplus/releases):

```
TLA2TOOLS=/path/to/tla2tools.jar verification/outbox/check.sh
```

It runs 12 configurations in about 10 s and fails when one ends otherwise than expected. `FULL=1` adds a check of the safety properties with leases that end, about 10 million states and two minutes. It is not part of `make verify` or CI.

## Bounds

Two dispatchers of two slots each, three messages: 1 and 2 of one key, 3 of another, and at most two claims of each message. The configurations turn on leases that end (`Expiry`), crashes of a dispatcher (`Crash`), commits whose acknowledgement is lost (`LostAck`) and shutdown (`Stop`). `Bug` names a fault put into the model on purpose, to show that a property can fail.

## How the model maps to the code

| Model | Code |
| --- | --- |
| `Begin`, then `Commit` | `Dispatcher::round`: the delete and the retry of the finished sends, each matched on `(id, lease_token)` through `unnest`, then the claim, in one transaction |
| `Abort` | `round` fails before its commit: `taken` is `None` and `finished` is kept |
| `LoseAck` | The commit happened but `round` returned an error: the same, while the rows changed |
| `Send` | `Dispatcher::carry` finishes. During a round its result goes to `meanwhile`, and to `finished` after it |
| `Free` | `concurrency - sending.len()`, and 0 once `stopping` |
| `Heads` | `outlast/src/sql/outbox_claim.sql`: a message whose lease is free or ended, with no older message of its key in the table |
| `Return` | `stopping && sending.is_empty() && (finished.is_empty() \|\| taken.is_none())` |
| `Expire` | `lease_until <= now()` |
| `CrashOf` | The process stops: what it held in memory is gone, the rows keep their lease |

The model leaves out: backoff (a failed message can be claimed again at once), the order of a claim among the heads (it takes any of them, up to `Free`), the locks between transactions (a round is one step), panics, kinds, `cancel`, the clock and the publishers.

## Properties

| Property | Meaning | Holds |
| --- | --- | --- |
| `Capacity` | A dispatcher sends no more messages at once than its slots | Always |
| `FenceSafe` | No write of a result changes a row whose token changed | Always |
| `HeadSafe` | A message is leased only when no older message of its key is in the table | Always |
| `DeleteSafe` | A message is deleted only after a send of it succeeded | Always |
| `StopSafe`, `NoClaimAfterStop` | A dispatcher that stops claims nothing more and returns with no send in flight | Always |
| `Tracked` | Every leased message is held by a running dispatcher, in a send or a result | Without crashes, lost acknowledgements, ended leases and shutdown |
| `OrderedOnce` | Each message is sent once, and those of a key in order | Without ended leases |
| `Ordered` | The messages of a key are sent in order, a repeat included | Without ended leases |

## Configurations

| Name | Expected |
| --- | --- |
| normal, crash, lost-ack, stop | No violation |
| drain | `NeverDrain` violated: every message can be delivered |
| late-send | `Ordered` violated with `wire = <<1, 2, 1>>`: a send that outlives its lease, LIMITS.md, Order |
| failed-final-write | `Tracked` violated: a dispatcher that stops returns when its last round fails, and the message waits for its lease, GUARANTEES.md |
| bug-skip-token | `FenceSafe` violated |
| bug-advance-on-failure | `DeleteSafe` violated |
| bug-drop-meanwhile | `Tracked` violated: clearing the results that finished during a round loses them |
| bug-over-claim | `Capacity` violated |
| bug-claim-while-stopping | `NoClaimAfterStop` violated |

The two violations that are not bugs match documented limits and the tests `a_running_dispatcher_takes_over_its_own_send_that_outlives_its_lease` and `a_dispatcher_shut_down_when_its_last_result_cannot_be_stored_leaves_the_message_to_its_lease`.
