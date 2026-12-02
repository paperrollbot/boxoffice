# 09 · Deploying in the middle of a sale

## The situation

A fix has to go out during an on-sale. The orchestrator sends `SIGTERM` to the
old instances while new ones start. A customer whose checkout is halfway through
a card payment must not be cut off, and two new instances must not both run the
schema migration.

## Shutting down without dropping requests

[`main.go`](../../cmd/boxoffice/main.go) runs the HTTP server and the background
workers in an `errgroup` under a context that is cancelled by `SIGTERM`/`SIGINT`.
On shutdown:

1. **Readiness turns red.** `/readyz` starts returning 503, so the load
   balancer stops sending new requests. `/healthz` (liveness) stays green, so
   the orchestrator doesn't think the process is dead and kill it early.
2. **Keep serving for `SHUTDOWN_DRAIN_DELAY`.** Load balancers poll readiness
   every few seconds. Closing the listener at once would refuse requests they
   are still sending our way.
3. **`http.Server.Shutdown`** stops accepting connections and waits up to
   `SHUTDOWN_TIMEOUT` for in-flight requests to finish, including that
   checkout.
4. **Workers have already stopped**, between batches. Nothing they had not
   processed is lost: expired holds and pending outbox messages are rows in
   the database, and the next instance picks them up.

Timeouts on the server (`ReadHeaderTimeout`, `ReadTimeout`, `WriteTimeout`,
`IdleTimeout`) bound how long one slow or malicious client can hold a connection
open, which also bounds how long shutdown can take.

Every background worker is written to be stopped at any moment: each unit of
work is one transaction, so it either happened or it didn't.

## Migrations during a rolling deploy

New instances apply migrations on startup. Several instances start together, so
[`postgres.Migrate`](../../internal/postgres/postgres.go) takes a PostgreSQL
**advisory lock** first:

```go
conn.Exec(ctx, "SELECT pg_advisory_lock($1)", migrationLockID)
```

One instance applies the migrations, each file in its own transaction. The
others wait at the lock, then find nothing left to do.
[`TestMigrate_ConcurrentInstancesApplyEachMigrationOnce`](../../internal/postgres/postgres_test.go)
starts five migrators at once against an empty database.

## Tracing one request through the logs

Logs are structured JSON (`log/slog`). Every request gets an `X-Request-ID`
(kept if a proxy already set one), which is returned to the client and attached
to every log line written during that request by a small `slog.Handler`
wrapper, [`requestid.LogHandler`](../../internal/requestid/requestid.go). When
a customer quotes the ID from an error screen, one search finds everything that
happened.

## Trade-offs

- **Migrations must be backwards compatible.** During a rolling deploy, old and
  new code run against the same schema at once. So changes are made in steps
  (add a column, deploy, backfill, then drop the old one), never in one
  breaking migration.
- **Migrating at startup** keeps a small service simple. A larger system would
  run migrations as a separate deploy step, so a slow migration cannot hold up
  instances from becoming ready.
