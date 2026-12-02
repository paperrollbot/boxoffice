# 06 · The hold expired while the card was being charged

## The situation

A customer starts paying 3 seconds before their hold expires. The payment
provider takes 5 seconds. Meanwhile, the reaper on another instance expires the
hold and the seats go back on sale, and someone else may already have them.
Then the charge succeeds.

The customer has paid for seats that are no longer theirs.

## Options considered

1. **Hold a database lock on the hold during the payment.** That keeps a
   transaction open across a network call to a third party, which can take
   seconds or hang. Locks, connections and the reaper all back up behind it.
   Ruled out.
2. **Extend the hold when payment starts.** This narrows the window but does not
   close it: the payment can still outlast the extension.
3. **Let it happen, notice, and undo it.** Charge without holding locks, then
   confirm in a short transaction. If the hold is gone by then, refund the
   charge. This is a *compensating action*, the core idea of the saga pattern.

Option 3 is what this service does.

## The fix

[`Checkout`](../../internal/booking/service.go):

```go
charge, err := s.payments.Charge(ctx, ...)         // no locks held during the call
...
booking, err := s.store.confirmHold(ctx, hold, charge, now)
switch {
case errors.Is(err, errHoldLost):
    // The hold ran out (or was cancelled) while the card was being charged.
    // We cannot deliver the seats, so the money goes back.
    return Booking{}, s.refund(ctx, hold, charge, "hold lost during payment", ErrHoldNotActive)
...
```

`confirmHold` flips the hold with a guarded update:

```sql
UPDATE holds SET status = 'confirmed' WHERE id = $1 AND status = 'active'
```

If that updates no rows, the hold is no longer active. Then there are two cases:

- the hold is already **confirmed** by a concurrent checkout of the same hold.
  That is a success, and the existing booking is returned
  ([03](03-double-charge.md));
- otherwise it **expired or was released**, so this is `errHoldLost`.

The refund itself goes through the [outbox](05-reliable-side-effects-outbox.md),
not a direct call. If the process dies right after the charge, the refund
request is already committed and the relay retries it until the provider
accepts it. The customer gets `409 hold_not_active`: "This reservation has
ended. Please choose your seats again."

## Proof

[`TestCheckout_HoldExpiresWhilePaying_ChargeIsRefunded`](../../internal/booking/booking_test.go)
plays out the race deterministically. The fake payment provider advances the
clock past expiry and runs the reaper *while the charge is in flight*. The test
checks that no booking exists and that exactly one refund is queued.

## A known gap, and the production fix

One case is still open. The charge succeeds, then the database write fails (for
example during a failover) **and** the client never retries. The money is taken
and the hold expires without a booking or a refund being queued.

Real payment flows close this with two tools I would add next:

1. **Authorise, then capture.** Reserve the money first (authorisation),
   confirm the booking, and only then capture it. An authorisation that is
   never captured expires at the bank by itself, so a crash costs the customer
   nothing.
2. **Reconciliation.** A daily job compares the provider's settlement report
   with the bookings table and refunds any charge without a booking.
