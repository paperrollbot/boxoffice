# 04 · The payment provider is slow, flaky, or down

## The situation

Every checkout calls an external payment service provider (PSP) over HTTP. On a
busy evening it can:

- answer slowly, so our requests pile up waiting;
- fail now and then (a 502 here, a reset connection there);
- go down completely for a few minutes.

## The fix: three tools that work together

All three live in [`payment.Client`](../../internal/payment/client.go), built
from the small, general pieces in [`internal/resilience`](../../internal/resilience).

### 1. A timeout on every attempt

`AttemptTimeout` (3s) bounds each HTTP call. Go's `http.Client` has no timeout
by default. Without one, a provider that hangs ties up a goroutine and a
connection per request until the process runs out of both.

### 2. Retries with exponential backoff and full jitter

[`Retry`](../../internal/resilience/retry.go) tries up to 3 times, but **only
for errors that may go away**: network errors, timeouts, `429` and `5xx`. A
declined card (`402`) or a malformed request (`4xx`) is marked
`resilience.Permanent` and returned immediately; sending it again won't change
the answer.

The wait between attempts is a random duration between 0 and
`BaseDelay × 2^attempt` ("full jitter"). Without the randomness, every client
that failed during an outage retries at the same moments and hits the recovering
provider in synchronised waves.

**Retries are only safe because every call carries an idempotency key** (see
[03](03-double-charge.md)). The provider recognises a retry and does not take
the money twice. Retrying a charge without one would be a bug.

### 3. A circuit breaker

During a real outage, retrying just multiplies the load on a provider that is
already down, and every customer waits through 3 timeouts to get an error.
The [`Breaker`](../../internal/resilience/breaker.go) watches the outcome of
recent calls:

```
          failure rate ≥ 50% of the last 50 calls
 closed ──────────────────────────────────────────► open ──(every call fails fast
   ▲                                                  │     with ErrCircuitOpen)
   │ trial call succeeds                              │ after 10s cooldown
   └──────────────── half-open ◄──────────────────────┘
                     (exactly one trial call; if it fails, back to open)
```

Declines and cancelled requests do not count as failures: the provider answered
correctly, or our own caller gave up.

The breaker sits *inside* the retry loop, so once it opens the remaining
attempts stop at once instead of being spent against an open circuit. The
customer gets `503 payment_unavailable` with `Retry-After`. Their seats stay
held, and they can pay a few seconds later with the same `Idempotency-Key`.

## Found by the load test: consecutive failures are the wrong signal

The first version opened the breaker after **5 consecutive failures**, a rule
that is easy to find in tutorials. Every unit test passed. Then
[`cmd/rush`](../../cmd/rush/main.go) ran 3,000 customers against a provider
failing 20% of requests, a rate retries handle easily:

| Breaker rule | Breaker trips | Checkouts answered 503 | Seats sold |
|---|---|---|---|
| 5 consecutive failures | in the first second; stays open | 1,140 | 224 / 600 |
| ≥ 50% failures over the last 50 calls | never (8 runs) | 0–5, all retried successfully | 588–598 / 600 |

At hundreds of calls per second, 5 failures in a row at a 20% failure rate are
not "the provider is down". They are a matter of seconds. The breaker opened
almost at once, and every checkout failed fast for the whole sale.

The fix was to judge the **failure rate over a sliding window** of recent calls,
the approach of resilience4j and Hystrix. The window size is a statistics
question, not a matter of taste. At a 20% failure rate, the chance that a window
of *n* calls has at least 50% failures is:

| Window | P(false trip) per window |
|---|---|
| 20 calls | 2.6 × 10⁻³ (once in a while under load; a test run hit it) |
| 50 calls | 2.1 × 10⁻⁶ |

The window is re-evaluated after every call, so a 1-in-400 chance comes up
during a busy sale. With 50 calls the breaker effectively never trips at a
modest failure rate, and during a real outage at hundreds of calls per second
it still fills in well under a second.

[`TestBreaker_StaysClosedUnderAModestFailureRate`](../../internal/resilience/breaker_test.go)
pins this down so it cannot come back.

## Watching it work

With the provider set to fail every request, response times for checkout drop
from ~250ms (3 attempts with backoff) to ~1ms as soon as the breaker opens:

```
attempt 16: 503 in 0.173340s
attempt 17: 503 in 0.137593s
attempt 18: 503 in 0.001150s   ← circuit open: fail fast
attempt 19: 503 in 0.001098s
```

When the provider comes back, the log shows the recovery on its own:

```json
{"msg":"payment circuit breaker changed state","from":"closed","to":"open"}
{"msg":"payment circuit breaker changed state","from":"open","to":"half-open"}
{"msg":"payment circuit breaker changed state","from":"half-open","to":"closed"}
```

## Proof

- [`client_test.go`](../../internal/payment/client_test.go): retries keep the
  same idempotency key, declines are not retried, a slow provider is cut off,
  and an open circuit does not call the provider at all.
- [`breaker_test.go`](../../internal/resilience/breaker_test.go),
  [`retry_test.go`](../../internal/resilience/retry_test.go)

## Trade-offs

- **One breaker per process.** Each instance learns about an outage on its own,
  which costs a few failed calls per instance. Sharing breaker state across
  instances would add a dependency to avoid a handful of failures.
- **Hand-written instead of a library.** The breaker is under 200 lines with
  its comments, so the behaviour is easy to read and test. In a larger codebase I would weigh
  that against `sony/gobreaker`.
