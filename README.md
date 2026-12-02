# BoxOffice

[![ci](https://github.com/paperrollbot/boxoffice/actions/workflows/ci.yml/badge.svg)](https://github.com/paperrollbot/boxoffice/actions/workflows/ci.yml)

A concert ticket booking backend in Go, built around the hardest minute of
selling tickets: the on-sale. Thousands of people want the same seats at the
same moment, cards get declined, the payment provider times out, apps retry,
and through all of it **no seat may be sold twice and no customer charged
twice**.

```text
$ make rush
Rushing event 1: 3000 customers (300 at a time) for 600 seats...

  time taken            1.238s
  hold attempts         8548
    seat already taken  8197
    rate limited        0
  checkout retries      3
  unexpected responses  0
  network errors        0
  bookings              351
  seats sold (clients)  592 of 600
  seats sold (database) 592

OK: every sold seat belongs to exactly one booking
```

*(3,000 simulated customers against a payment provider that fails 20% of
requests. The numbers vary from run to run; the last line must not. The few
seats left unsold are ones no customer happened to pick in their three tries.)*

## Problems this service solves

Each row links to a short case study: the situation, why the obvious code
fails, the fix, and the test that proves it.

| # | Problem | Technique |
|---|---------|-----------|
| 01 | [Two people buy the same seat at the same moment](docs/case-studies/01-overselling.md) | `SELECT … FOR UPDATE` in a fixed lock order (no deadlocks), all-or-nothing holds, a `CHECK` constraint as a last line of defence |
| 02 | [Customers reserve seats and never pay](docs/case-studies/02-abandoned-holds.md) | Expiring holds and a background reaper with `FOR UPDATE SKIP LOCKED`, safe on every instance, no leader election |
| 03 | ["I was charged twice"](docs/case-studies/03-double-charge.md) | `Idempotency-Key` middleware (Stripe-style) plus an idempotency key passed on to the payment provider |
| 04 | [The payment provider is slow, flaky, or down](docs/case-studies/04-flaky-payment-provider.md) | Per-attempt timeouts, retry with exponential backoff and full jitter, a failure-rate circuit breaker, **tuned after a load test caught a bug** |
| 05 | [The confirmation that never arrived](docs/case-studies/05-reliable-side-effects-outbox.md) | Transactional outbox, a relay with `SKIP LOCKED`, backoff and dead letters, idempotent consumers |
| 06 | [The hold expired while the card was being charged](docs/case-studies/06-hold-expires-during-payment.md) | A compensating refund through the outbox (saga style), with the known gap and its production fix |
| 07 | [Bots hammering the booking endpoint](docs/case-studies/07-bot-traffic-rate-limiting.md) | A token bucket per customer, `429` with an exact `Retry-After` |
| 08 | [Twenty thousand people refreshing one page](docs/case-studies/08-cache-stampede.md) | Short-TTL cache plus `singleflight`, with the load detached from the caller's cancellation |
| 09 | [Deploying in the middle of a sale](docs/case-studies/09-zero-downtime-deploys.md) | Graceful shutdown with readiness draining, migrations under an advisory lock, request IDs in every log line |

## How a purchase works

```mermaid
sequenceDiagram
    actor C as Customer
    participant API as BoxOffice API
    participant DB as PostgreSQL
    participant PSP as Payment provider
    participant R as Outbox relay

    C->>API: POST /v1/holds {seat_ids}
    API->>DB: lock seats (FOR UPDATE), insert hold
    API-->>C: 201 hold, expires in 10 min

    C->>API: POST /v1/holds/{id}/checkout (Idempotency-Key)
    API->>PSP: charge (idempotency key per hold and card)
    PSP-->>API: charge ok
    API->>DB: confirm hold, insert booking and outbox message (one transaction)
    API-->>C: 201 booking

    R->>DB: claim pending messages (SKIP LOCKED)
    R->>C: confirmation (via the notification service)
```

If the customer walks away, the reaper expires the hold and the seats go back
on sale. If the hold expires *during* the payment, the charge is refunded
through the outbox.

## Architecture

```mermaid
flowchart LR
    subgraph instance["boxoffice (each instance)"]
        API["HTTP API<br/>net/http"] --> SVC["booking.Service"]
        API --> CACHE["availability cache<br/>TTL + singleflight"]
        SVC --> PAY["payment.Client<br/>timeout · retry · breaker"]
        REAP["hold reaper"] --> SVC
        RELAY["outbox relay"]
    end
    SVC --> PG[("PostgreSQL")]
    CACHE --> PG
    RELAY --> PG
    PAY --> PSP["payment provider"]
    RELAY --> PAY
    RELAY --> NOTIFY["notification service"]
```

Every instance is identical and stateless. All coordination between them goes
through PostgreSQL: row locks, `SKIP LOCKED` work queues, and an advisory lock
for migrations.

## Run it

You need Go 1.27+ and Docker.

```sh
make up     # PostgreSQL, the mock payment provider (10% failures), the service
make seed   # one concert, 600 seats in three price zones
make rush   # 3,000 customers, 600 seats
```

Or walk through a purchase by hand:

```sh
# What's on sale?
curl localhost:8080/v1/events/1/availability

# Hold two seats for 10 minutes
curl -X POST localhost:8080/v1/holds \
  -H 'X-Customer-ID: alice' -H 'Idempotency-Key: 3f1c…' \
  -d '{"event_id": 1, "seat_ids": [1, 2]}'

# Pay (send it twice: same booking, one charge)
curl -X POST localhost:8080/v1/holds/<hold-id>/checkout \
  -H 'X-Customer-ID: alice' -H 'Idempotency-Key: 9a7e…' \
  -d '{"card_token": "tok_visa"}'
```

To watch the circuit breaker work, make the provider fail every request:
`PSP_FAILURE_RATE=1 docker compose up -d mockpsp`.

## API

| Method | Path | |
|--------|------|-|
| `GET` | `/v1/events/{id}/availability` | Seats left per section (cached ~1s) |
| `GET` | `/v1/events/{id}/seats?section=A` | Seat map |
| `POST` | `/v1/holds` | Reserve seats. Needs `Idempotency-Key`; rate limited |
| `POST` | `/v1/holds/{id}/checkout` | Pay and get a booking. Needs `Idempotency-Key`; rate limited |
| `DELETE` | `/v1/holds/{id}` | Release a hold (idempotent) |
| `GET` | `/v1/bookings/{id}` | A customer's booking |
| `GET` | `/healthz`, `/readyz` | Liveness, readiness |

Customer identity comes in the `X-Customer-ID` header, set by the API gateway
after authentication. Errors always look like this:

```json
{"error": {"code": "seats_unavailable", "message": "…", "details": {"seat_ids": [2]}}}
```

## Tests

```sh
go test ./...
```

No Docker needed. The tests run against **real PostgreSQL**: an embedded
server is downloaded on the first run, or the one in `TEST_DATABASE_URL` is
used (as in CI). Each test gets its own database, cloned from a migrated template,
so tests never share state.

They run against a real database because the guarantees this service makes
live there. A mocked repository would pass the overselling test with or without
the row lock. With PostgreSQL, deleting `FOR UPDATE` makes the test fail:

```text
--- FAIL: TestHoldSeats_RushNeverOversells
    booking_test.go:228: seat 9 sold twice: holds bf5d19c5-… and e744c9eb-…
```

The concurrency tests use real goroutines. The time-dependent ones (expiry,
breaker cooldown, rate limits, outbox backoff) use an injected clock, so they
are fast and never flaky.

## Project layout

```text
cmd/
  boxoffice/      the service: wiring, background workers, graceful shutdown
  mockpsp/        a fake payment provider that can be told to be slow or flaky
  rush/           the on-sale load test
internal/
  booking/        holds, checkout, expiry. The core rules and their SQL
  catalog/        event pages, the seat map, the availability cache
  payment/        the payment provider client
  resilience/     retry with backoff, circuit breaker
  outbox/         transactional outbox and relay
  notify/         customer notifications (outbox consumer)
  httpapi/        routes, handlers, idempotency, rate limiting, error mapping
  postgres/       connection pool, migrations
  requestid/      request IDs in responses and logs
  pgtest/         a fresh PostgreSQL database per test
migrations/       SQL schema, embedded in the binary
docs/case-studies/
```

## Choices worth explaining

- **PostgreSQL does the coordinating.** Seat locks, work queues and migration
  locks all use the database that already holds the truth, so there's nothing
  to keep in sync and one less system to run. Redis would come in only for
  limits that must hold across instances (see 07).
- **Plain SQL with `pgx`, no ORM.** The locking clauses are the interesting
  part of this code and should be in plain sight.
- **The standard library first.** `net/http` routing, `log/slog`, `errgroup`.
  Five direct dependencies (one of them only for tests), each doing
  something the standard library does not.
- **Business rules live in one place.** `booking.Service` decides; `store` only
  runs SQL; `httpapi` maps errors to status codes in a single function.

## What I would add next

- **Authorise-then-capture payments and a daily reconciliation job.** This
  closes the one known gap described in
  [case study 06](docs/case-studies/06-hold-expires-during-payment.md).
- **Metrics and tracing** (Prometheus, OpenTelemetry): checkout latency,
  breaker state, outbox lag, holds expired per minute.
- **A per-customer seat cap across orders**, serialised with an advisory lock
  per customer and event.
- **A virtual waiting room** for stadium-sized on-sales, so the API sees a
  steady flow instead of the spike.
