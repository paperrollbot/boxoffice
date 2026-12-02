# 07 · Bots hammering the booking endpoint

## The situation

Scalper bots fire hundreds of hold requests per second at an on-sale, hoping to
grab the best seats before people can click. Each request costs a database
transaction with row locks, which real customers are queueing for.

## The fix: a token bucket per customer

[`RateLimiter`](../../internal/httpapi/ratelimit.go) gives every customer a
bucket of `RATE_LIMIT_BURST` tokens (5), refilled at `RATE_LIMIT_PER_SECOND`
(2). Each `POST /v1/holds` or checkout takes one token. A person clicking
around never runs out; a bot runs dry in a second and gets:

```
HTTP/1.1 429 Too Many Requests
Retry-After: 1

{"error":{"code":"rate_limited","message":"Too many requests. Please slow down."}}
```

The rejection happens in memory, before any database work, so a bot costs
almost nothing.

Details that matter:

- **The token bucket comes from `golang.org/x/time/rate`**, the maintained
  implementation, rather than a hand-rolled counter. A fixed-window counter
  allows a double burst at each window boundary; a token bucket doesn't.
- **`Retry-After` is exact.** A reservation (`ReserveN`) tells us when the next
  token will be ready. The request is rejected, so the reservation is cancelled
  and the token goes back. Otherwise a client hammering while throttled would
  push its own next slot further and further out
  ([`TestRateLimiter_RejectedRequestsDoNotUseUpTokens`](../../internal/httpapi/ratelimit_test.go)).
- **Memory is bounded.** A housekeeping job forgets customers who have been idle
  for 10 minutes. Their buckets would have refilled by then anyway, so
  forgetting them changes nothing.
- **Keyed by customer, not IP.** Thousands of real customers can share one
  carrier-grade NAT IP on mobile networks. Limiting by IP would throttle them
  together.

## Proof

[`ratelimit_test.go`](../../internal/httpapi/ratelimit_test.go) uses a fake
clock: burst, throttle, refill after `Retry-After`, independent customers,
pruning. [`TestAPI_RateLimitsEachCustomer`](../../internal/httpapi/api_test.go)
checks the 429 and `Retry-After` over HTTP while another customer is unaffected.

## Trade-offs

- **Limits are per instance.** With N instances a customer can get up to N× the
  limit. That is fine for slowing bots down. A hard global limit would move the
  buckets to Redis (`GCRA` or a Lua token bucket) behind the same middleware.
- **This is one layer, not the whole defence.** Bots can create many accounts.
  In production this sits behind bot detection at the edge (CAPTCHA, device
  fingerprinting) and the per-order seat limit (`MAX_SEATS_PER_HOLD`).
