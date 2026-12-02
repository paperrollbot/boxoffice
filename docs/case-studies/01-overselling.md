# 01 · Two people, one seat

## The situation

Tickets for a popular concert go on sale at 10:00. At 10:00:01 there are
thousands of requests for a few hundred seats, and many of them ask for the
same seat in the same millisecond. Exactly one of them may get it.

## Why the obvious code fails

```go
seat := db.GetSeat(id)          // both requests read "available"
if seat.Status == "available" {
    db.MarkHeld(id, holdID)     // both write "held"; the second overwrites the first
}
```

Both requests pass the check before either one writes. Each customer is told the
seat is theirs. Checking in application code cannot fix this: the read and the
write have to be one step, and only the database can guarantee that.

## The fix: lock the rows, in a fixed order

[`createHold`](../../internal/booking/store.go) runs in one transaction:

```sql
SELECT id, status, price_satang
FROM seats
WHERE event_id = $1 AND id = ANY($2)
ORDER BY id
FOR UPDATE
```

`FOR UPDATE` puts a row lock on every requested seat. A second transaction that
wants any of those seats waits at this line until the first one commits. Then it
reads the seat again, now `held`, and returns `409 seats_unavailable`, listing
the seats it lost so the app can grey them out.

`ORDER BY id` is there because a customer can ask for several seats at once.
Say Alice asks for seats 7 and 8 and Bob asks for 8 and 7. If each locked the
seats in the order requested, Alice would hold 7 and wait for 8 while Bob holds
8 and waits for 7: a deadlock. When everyone locks in ascending ID order, both
go for seat 7 first and one simply waits for the other. The service sorts the
IDs before they reach the query.

A hold is all or nothing. If one requested seat is taken, none of them are
reserved. Nobody wants two seats that aren't next to each other.

### A second line of defence

The schema has a constraint too:

```sql
CONSTRAINT seats_hold_matches_status CHECK ((status = 'available') = (hold_id IS NULL))
```

Code changes over the years, and a future bug should fail loudly here rather than
quietly sell a seat that points at no order.

## Proof

[`TestHoldSeats_RushNeverOversells`](../../internal/booking/booking_test.go)
sends 300 concurrent customers after 30 seats, each asking for 1 to 4 random,
overlapping seats in random order. It checks that no seat ends up in two holds,
and that the database agrees with what the winners were told.

[`TestHoldSeats_OnlyOneOfManyConcurrentRequestsForTheSameSeatsWins`](../../internal/booking/booking_test.go)
sends 100 requests for the same two seats, half of them in reverse order: exactly
one wins, and none deadlocks.

To check that the tests have teeth, delete the `FOR UPDATE` line and run them:

```
--- FAIL: TestHoldSeats_RushNeverOversells
    booking_test.go:228: seat 9 sold twice: holds bf5d19c5-… and e744c9eb-…
```

The tests run against real PostgreSQL. A mocked repository would pass them with
or without the lock.

## Trade-offs

- **Why not Redis locks?** PostgreSQL already holds the truth about seats, so a
  lock in the same database cannot disagree with it. A Redis lock adds a second
  system that has to stay consistent with the first, plus a new failure mode
  (lock expiry while the holder is still working).
- **Why not optimistic locking (a version column)?** Under heavy contention
  most optimistic attempts fail and retry. A short row lock lets losers queue
  for a few milliseconds and get a definite answer.
- **Hot rows.** Every request for one popular seat queues on one row lock. The
  transaction is a few milliseconds long, so this holds up well for seat maps.
  At a much larger scale (a stadium of general-admission tickets), the next
  step is a virtual waiting room in front of the API.
