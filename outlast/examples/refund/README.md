# A refund that waits for a person

Run `cargo run --example refund` and `cargo test --example refund` with Docker running.
The [example](../refund.rs) starts one temporary PostgreSQL server. It closes the pool
at each stop and starts the next instance with a new pool. The fake receiver shares
the database for convenience and commits in its own transaction. Inserting a row in
`refunds` is the whole refund.

## Who can approve

The application authenticates the person and checks their permission for the request
and revision they saw. `Actor` stands in for that trusted decision. Never take the
role from a request body or give a model access to the approval handler. A suggestion
can prepare a draft. Only the human path submits an approval.

The saga stores the request ID, revision, amount in minor units and expiry in Unix
microseconds. An edit increments the revision and keeps the original expiry.
A stale approval leaves the request waiting. `Delivery::Handled` means the saga
processed an event. Check the committed state to learn the decision.

The approval window ends at equality. Both expiry and the deadline use PostgreSQL
`now()` in the preparation transaction. An approval uses the start of its own
transaction, even if it waits for a lock. Start a fresh, short transaction after
authorization. A clock adjustment can move this boundary. A late worker cannot
extend it. A worker that ends the saga first wins. If a timely approval wins the
row lock, it cancels the deadline and commits Pending and the outbox command
together. A worker already waiting on the row is fenced. Expiry limits the wait
for approval. An approved command can be delivered later.

## When the reply is lost

The accepted approval's UUID becomes the operation ID. Pending stores it with the
approved terms. The outbox assigns a separate message ID, also used here for the
one reply. The receiver records the operation in its inbox and writes the result
under a unique operation key in the same transaction. It rejects different terms
under that key. A repeat reads the original result.

The first send fails after that commit. The example checks the receiver row to
demonstrate the failure. The caller still knows only Pending. The dispatcher
retries the original command, with zero backoff for the demonstration. Use backoff
in a service. Only a matching result moves Pending to Paid. If the sender stops
after recording Paid but before removing the outbox row, another attempt is safe.
Delivery remains at least once.

A real external call cannot commit with a local inbox insert. Require a provider
that can deduplicate the operation and return its outcome or look it up. If the
outcome cannot be established, stop automatic sends and investigate before issuing
another refund.

## Find and recover a request

Start with the saga and its deadline. Bind the request ID as $1.

```sql
SELECT s.state, s.updated_at, s.ended_at, d.id, d.due_at, d.attempts,
       d.failed_at, d.last_error
FROM outlast_saga s LEFT JOIN outlast_deadline d ON d.id = s.deadline_id
WHERE s.kind = 'refund' AND s.id = $1;
```

- For Waiting, inspect `deadline::late` and `deadline::failed`. Match the deadline
  ID and check the worker and last error. Fix the cause, call `deadline::run_again`
  on the failed ID and run the worker. If it returns false, reload before acting.
  The [tests](tests.rs) exhaust one attempt and recover it.
- For Pending, inspect `outbox::late` for kind `refund` and the request key. Look up
  the operation at the receiver. Compare all terms. Restore the dispatcher to retry
  the same command. If the command is missing, reconcile a verified stored result
  through the reply handler. Escalate missing or conflicting evidence. Never mint a
  fresh operation ID to clear Pending.
- Paid and Expired are terminal. Keep request IDs unique. Keep saga inbox receipts,
  ended instances and receiver records through every retry, manual replay and
  restore window. After `inbox::forget` an old message can be first again. The
  receiver's unique result row still protects it. Losing both records allows a
  second effect. After `saga::forget_ended` and receipt cleanup a replay can start
  the workflow again. Retries have no fixed end, so no finite retention is safe
  without a bound on replay. Stop retries before a provider's key expires.

## Gaps seen here

The application reads database time before the synchronous decision and reads
stored state to distinguish approval from an ignored event. Operators correlate
saga, deadline, outbox and receiver records themselves. The current state does
not give an audit history of who approved each revision. Keep that evidence in
application tables in the approval transaction when needed. This example needs
no extra checkpoint or task scheduler.
