# 02 · Customers who reserve and never pay

## The situation

Holding a seat takes it off sale while the customer types in their card. Many
people close the tab instead. If those seats stay held forever, the concert
"sells out" with half the seats empty.

## The fix: holds expire, and a reaper takes the seats back

Every hold gets `expires_at = now + HOLD_TTL` (10 minutes by default). A
background job,
[`ExpireStaleHolds`](../../internal/booking/service.go), runs every
`REAPER_INTERVAL` (5 seconds) and puts the seats of unpaid, expired holds back on
sale:

```sql
WITH due AS (
    SELECT id FROM holds
    WHERE status = 'active' AND expires_at <= $1
    ORDER BY expires_at
    LIMIT $2
    FOR UPDATE SKIP LOCKED
)
UPDATE holds SET status = 'expired', updated_at = $1
FROM due WHERE holds.id = due.id
RETURNING holds.id
```

followed by freeing those holds' seats, in the same transaction.

### Running on every instance

The service runs as several instances behind a load balancer, and every one of
them runs the reaper. That needs no leader election:

- `FOR UPDATE SKIP LOCKED` makes each reaper claim rows that no one else has
  locked and skip the rest. Two reapers split the work instead of doing it
  twice or waiting on each other.
- It also skips a hold that a checkout has locked at that moment. The reaper
  never blocks a customer who is paying. If that hold is still unpaid on the
  next pass, it is expired then.

### Small batches

Each pass expires at most `ReapBatchSize` holds per transaction and loops until
none are left. A short transaction holds its locks briefly, so customers booking
seats at the same time do not notice the reaper at work.

The partial index
`holds_active_expires_at_idx ON holds (expires_at) WHERE status = 'active'`
keeps that query cheap no matter how many old holds pile up in the table.

## Proof

[`TestExpireStaleHolds_PutsUnpaidSeatsBackOnSale`](../../internal/booking/booking_test.go)
uses a fake clock. One second before expiry nothing happens. At expiry all five
holds expire, across several batches, and the seat can be held by the next
customer.

## Trade-offs

- **Seats come back up to `REAPER_INTERVAL` late.** Holds could also be expired
  "lazily" when someone else asks for the seat, but that spreads the expiry
  logic into the hot path. A few seconds of delay on a 10-minute hold is a
  better deal.
- **Checkout also checks the clock** and refuses to charge for a hold past its
  `expires_at`, even if the reaper has not run yet. For the race between a
  last-second payment and the reaper, see
  [06 · Hold expires during payment](06-hold-expires-during-payment.md).
