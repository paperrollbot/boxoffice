# 03 · "I was charged twice"

## The situation

A customer on a train taps **Pay**. The request reaches the server and the card
is charged, but the response is lost in a tunnel. The app sees a timeout and
does what apps do: it tries again. Or the customer double-taps. Either way the
server gets the same purchase twice, and without protection it charges twice.

Retrying is the right thing for a client to do. The server's job is to make it
safe.

## The fix, layer 1: an `Idempotency-Key` on our API

`POST /v1/holds` and `POST /v1/holds/{id}/checkout` require an
`Idempotency-Key` header: a unique value the client creates once per purchase
attempt and reuses on every retry of it. The
[middleware](../../internal/httpapi/idempotency.go) works like Stripe's:

1. **Claim the key** with `INSERT … ON CONFLICT DO NOTHING` on
   `(customer_id, key)`. The primary key makes this atomic: of twenty
   concurrent copies of a request, exactly one insert succeeds.
2. The winner runs the handler. Its response is **recorded and saved** against
   the key before it is sent.
3. Everyone else gets either:
   - the **saved response, replayed**, with `Idempotent-Replayed: true`, once
     the first request is done, or
   - `409 request_in_progress` with `Retry-After: 1` while it is still running.

The details that make it hold up in production:

| Case | Behaviour |
|------|-----------|
| Same key, **different body** | `422 idempotency_key_reused`. A request fingerprint (SHA-256 of method, path and body) is stored with the key, so an unrelated response is never replayed. |
| Handler returned **5xx** | The key is deleted, not saved. The failure may be temporary, and the retry should run again instead of replaying the error forever. 4xx answers are final and are saved. |
| Client **hung up** mid-request | The response is still saved (`context.WithoutCancel`), because that client is about to retry. |
| Instance **crashed** mid-request | The key is stuck in `processing`. After `lockTimeout` (1 minute) a retry with the same fingerprint takes the key over. |
| Another **customer** uses the same key | Keys are scoped per customer, so nobody can read someone else's saved response by guessing a key. |
| Old keys | Deleted after 24 hours by the housekeeping job. |

## The fix, layer 2: an idempotency key on the payment provider

Layer 1 protects one client retrying one request. It does not help if two
*different* requests charge the same hold, say two browser tabs. So
[`Checkout`](../../internal/booking/service.go) also sends the payment provider
an idempotency key:

```go
// checkout:<hold id>:<hash of card token>
IdempotencyKey: chargeKey(hold.ID, cardToken)
```

The same hold paid with the same card always maps to the same key, so the
provider returns the original charge instead of taking money again. Paying with
a *different* card after a decline is a new payment, so it gets a new key.

If two tabs race with two different cards, both charges can succeed. The first
one to confirm the hold wins. The other notices that the booking was paid by a
different charge and **refunds its own**.

## Proof

- [`TestCheckout_ConcurrentDuplicateRequestsChargeOnce`](../../internal/booking/booking_test.go):
  20 concurrent checkouts of one hold all return the same booking. The card is
  charged once, and one booking row exists.
- [`TestAPI_RetriedCheckoutReplaysTheFirstResponse`](../../internal/httpapi/api_test.go):
  byte-identical replay, `Idempotent-Replayed: true`, one charge at the provider.
- [`TestAPI_ConcurrentRequestsWithTheSameKeyRunOnce`](../../internal/httpapi/api_test.go)
- [`TestAPI_FailedRequestCanBeRetriedWithTheSameKey`](../../internal/httpapi/api_test.go):
  the payment provider is down (503), comes back, and the same key now succeeds.
- [`TestAPI_StaleInProgressKeyIsTakenOver`](../../internal/httpapi/api_test.go)
- [`TestAPI_KeyReusedForADifferentRequestIsRejected`](../../internal/httpapi/api_test.go),
  [`TestAPI_KeysAreScopedToTheCustomer`](../../internal/httpapi/api_test.go)

## Trade-offs

- **The saved response is stored as-is**, status and JSON body only. It is
  enough for this API; a general-purpose version would save chosen headers too.
- **`409 in progress` instead of waiting.** The duplicate could block until the
  first request finishes, but that ties up a connection per duplicate. Telling
  the client to come back in a second is cheaper and just as correct.
