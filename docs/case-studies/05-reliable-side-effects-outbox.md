# 05 · The confirmation that never arrived

## The situation

After a booking is saved the customer must get a confirmation, and in the cases
from [06](06-hold-expires-during-payment.md) a refund must be sent to the
payment provider. These side effects go to other systems, and they must happen
**if and only if** the database change happened.

## Why the obvious code fails

```go
tx.Commit()
notifier.Send(confirmation)   // the process is killed by a deploy right here
```

The booking exists but the email never goes out. Swapping the two lines is
worse: the email goes out, then the commit fails, and the customer has a
confirmation for a booking that does not exist. A database and an email service
cannot share a transaction.

## The fix: a transactional outbox

[`outbox.Enqueue`](../../internal/outbox/outbox.go) writes the message into an
`outbox_messages` table **inside the same transaction** as the booking:

```go
// in confirmHold, inside the transaction that inserts the booking:
return outbox.Enqueue(ctx, tx, TopicBookingConfirmed, BookingConfirmed{...})
```

Either both are committed or neither is. The problem shrinks from "two systems
must agree" to "deliver what is in this table", which can be retried as often
as needed.

A [`Relay`](../../internal/outbox/outbox.go) runs on every instance and
delivers pending messages to the handler registered for their topic:

```sql
SELECT id, topic, payload, attempts
FROM outbox_messages
WHERE status = 'pending' AND available_at <= $1
ORDER BY id
LIMIT $2
FOR UPDATE SKIP LOCKED
```

- **Several relays share the work.** `SKIP LOCKED` lets each instance claim a
  different batch, the same technique as the [hold reaper](02-abandoned-holds.md).
- **Failures back off.** A failed delivery is retried after 2s, 4s, 8s … up to
  5 minutes, so a struggling downstream is not hammered.
- **Poison messages are parked.** After `MaxAttempts` a message is marked
  `dead` and logged as an error. It stays in the table, so someone can inspect
  it and re-drive it by setting it back to `pending`.

## At-least-once, so handlers are idempotent

A relay can crash after the handler succeeded but before the message was marked
published, so the message is delivered again. Exactly-once delivery is not on
offer; at-least-once delivery plus **idempotent handlers** is:

- **Refunds** use the key `refund:<charge id>`. A second delivery hits the
  provider's idempotency check and refunds nothing.
- **Notifications** carry `outbox-<message id>` as their idempotency key, so the
  notification service can drop the duplicate.

## Proof

[`outbox_test.go`](../../internal/outbox/outbox_test.go):

- a committed message is delivered, and only once;
- a message written in a **rolled-back** transaction never exists;
- failures back off, are not retried early, and end up `dead`;
- **four relays running at once** deliver each of 60 messages exactly once.

## Trade-offs

- **Polling, not change data capture.** The relay checks every second. Debezium
  on the WAL would cut that delay but adds a Kafka Connect cluster to run. A
  one-second delay on a confirmation email is fine.
- **The claim lasts as long as the handlers run.** The claimed rows stay locked
  for the whole batch, which keeps the code simple. Small batches and a handler
  timeout keep that short. With slow handlers, the next step would be a lease
  column (`locked_until`) instead of a long transaction.
- **No ordering guarantee.** A failed message backs off while later ones go
  ahead. These consumers don't depend on order, and a consumer that does must
  order by its own data.
- **In production** the relay's handlers would publish to a broker (Kafka, SNS)
  instead of calling the notifier directly. The `Handler` interface stays the
  same.
