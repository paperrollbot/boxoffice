# 08 · Twenty thousand people refreshing one page

## The situation

In the minutes before an on-sale, everyone sits on the event page pressing
refresh. Each refresh asks the same question, "how many seats are left in each
section?", and each one runs the same aggregate query over the seats table.

## Why a plain cache is not enough

Caching for one second helps, but the moment the entry expires, every request
that arrives before the first reload finishes misses the cache and runs the
query too. At 20,000 requests per second and a 50ms query, that is about 1,000
identical queries at once, every second. This is a **cache stampede**.

## The fix: short TTL + singleflight

[`AvailabilityCache`](../../internal/catalog/cache.go) combines two techniques:

1. **A 1-second TTL.** "About 120 seats left" may be a second old. Holding a
   seat always checks the database under a row lock
   ([01](01-overselling.md)), so a stale count can never sell a seat twice.
2. **`singleflight`.** On a miss, only one request per event runs the query.
   Every other request that arrives meanwhile waits for that result. A thousand
   concurrent misses become one query.

The endpoint also sends `Cache-Control: public, max-age=1`, so a CDN in front of
the service can absorb the same traffic before it reaches us.

### The subtle part: whose context is it?

The shared load runs with the context of whichever request started it. If that
customer closes the tab, their context is cancelled and the query aborts, and
every request waiting on the same flight fails with them. So the load runs
detached:

```go
ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.loadTimeout)
```

Each waiting caller still honours *its own* cancellation, through `DoChan` and a
`select`.

## Proof

[`cache_test.go`](../../internal/catalog/cache_test.go):

- **200 concurrent requests → 1 database query.**
- The entry is reloaded after the TTL.
- Errors are **not cached**, so a failed load is retried by the next request
  instead of serving the error for a second.
- `TestAvailabilityCache_CallerCancellationDoesNotFailOtherWaiters`: the request
  that started the load gives up; the other waiter still gets the result.

## Trade-offs

- **In-process cache.** Each instance queries once per second per event, which
  is trivial load. A shared cache (Redis) would save little and add a hop.
- **The cache map is never pruned.** Only successful loads are stored, so it
  can only hold real events. That is a few hundred entries, not an attack
  surface. A service with millions of keys would use an LRU instead.
