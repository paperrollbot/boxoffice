// Command boxoffice runs the ticket booking API and its background workers.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/paperrollbot/boxoffice/internal/booking"
	"github.com/paperrollbot/boxoffice/internal/catalog"
	"github.com/paperrollbot/boxoffice/internal/config"
	"github.com/paperrollbot/boxoffice/internal/httpapi"
	"github.com/paperrollbot/boxoffice/internal/notify"
	"github.com/paperrollbot/boxoffice/internal/outbox"
	"github.com/paperrollbot/boxoffice/internal/payment"
	"github.com/paperrollbot/boxoffice/internal/postgres"
	"github.com/paperrollbot/boxoffice/internal/requestid"
	"github.com/paperrollbot/boxoffice/internal/resilience"
	"github.com/paperrollbot/boxoffice/migrations"
)

func main() {
	if err := run(); err != nil {
		slog.Error("boxoffice stopped", "err", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	log := slog.New(requestid.LogHandler{Handler: slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel})})

	// SIGTERM is how Kubernetes, ECS and docker stop a container.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := postgres.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := postgres.Migrate(ctx, pool, migrations.FS); err != nil {
		return err
	}

	payments := payment.NewClient(payment.Options{
		BaseURL:        cfg.PSPBaseURL,
		AttemptTimeout: 3 * time.Second,
		Retry:          resilience.Retry{MaxAttempts: 3, BaseDelay: 100 * time.Millisecond, MaxDelay: time.Second},
		Breaker: resilience.NewBreaker(resilience.BreakerOptions{
			Window:       50, // see docs/case-studies/04-flaky-payment-provider.md for why 50
			FailureRatio: 0.5,
			Cooldown:     10 * time.Second,
			OnStateChange: func(from, to resilience.State) {
				log.Warn("payment circuit breaker changed state", "from", from, "to", to)
			},
		}),
	})

	bookings := booking.NewService(pool, payments, booking.Options{
		HoldTTL:         cfg.HoldTTL,
		MaxSeatsPerHold: cfg.MaxSeatsPerHold,
		ReapBatchSize:   500,
	}, log)

	catalogStore := catalog.NewStore(pool)
	idempotency := httpapi.NewIdempotency(pool, log)
	limiter := httpapi.NewRateLimiter(cfg.RateLimitPerSecond, cfg.RateLimitBurst)

	relay := outbox.NewRelay(pool, map[string]outbox.Handler{
		booking.TopicBookingConfirmed: notify.BookingConfirmedHandler(notify.LogSender{Log: log}),
		booking.TopicRefundRequested:  booking.RefundHandler(payments),
	}, outbox.RelayOptions{BatchSize: 50, MaxAttempts: 10, HandlerTimeout: 10 * time.Second}, log)

	var draining atomic.Bool
	server := &http.Server{
		Addr: cfg.HTTPAddr,
		Handler: httpapi.NewHandler(httpapi.Deps{
			Bookings:     bookings,
			Catalog:      catalogStore,
			Availability: catalog.NewAvailabilityCache(catalogStore.Availability, cfg.AvailabilityCacheTTL),
			Idempotency:  idempotency,
			RateLimiter:  limiter,
			Ready: func(ctx context.Context) error {
				if draining.Load() {
					return errors.New("shutting down")
				}
				return pool.Ping(ctx)
			},
			Log: log,
		}),
		// Without these, one slow or malicious client can hold a connection
		// open forever.
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	g, ctx := errgroup.WithContext(ctx)

	g.Go(func() error {
		log.Info("listening", "addr", cfg.HTTPAddr)
		if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})

	g.Go(func() error {
		return runEvery(ctx, log, "expire-holds", cfg.ReaperInterval, func(ctx context.Context) error {
			n, err := bookings.ExpireStaleHolds(ctx)
			if n > 0 {
				log.Info("expired unpaid holds", "count", n)
			}
			return err
		})
	})

	g.Go(func() error {
		return runEvery(ctx, log, "outbox-relay", cfg.OutboxInterval, func(ctx context.Context) error {
			// Keep going while there is a backlog instead of waiting a full
			// interval between batches.
			for {
				n, err := relay.ProcessBatch(ctx)
				if err != nil || n == 0 {
					return err
				}
			}
		})
	})

	g.Go(func() error {
		return runEvery(ctx, log, "housekeeping", time.Minute, func(ctx context.Context) error {
			limiter.Prune()
			_, err := idempotency.DeleteExpired(ctx)
			return err
		})
	})

	g.Go(func() error {
		<-ctx.Done()
		return shutdown(server, &draining, cfg, log)
	})

	return g.Wait()
}

// shutdown stops the server without dropping requests that are in flight.
//
//  1. Readiness turns red, so the load balancer stops sending new traffic.
//  2. We keep serving for ShutdownDrainDelay while it notices.
//  3. The server stops accepting connections and waits, up to
//     ShutdownTimeout, for in-flight requests (say, a checkout halfway
//     through a payment) to finish.
//
// Background workers have already stopped by now. Anything they had not
// processed is still in the database for the next instance.
func shutdown(server *http.Server, draining *atomic.Bool, cfg config.Config, log *slog.Logger) error {
	log.Info("shutting down", "drain_delay", cfg.ShutdownDrainDelay)
	draining.Store(true)
	time.Sleep(cfg.ShutdownDrainDelay)

	ctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		return err
	}
	log.Info("shutdown complete")
	return nil
}

// runEvery calls fn on a fixed interval until ctx is cancelled. A failed run
// is logged and tried again on the next tick: one bad database round trip must
// not take the whole process down.
func runEvery(ctx context.Context, log *slog.Logger, name string, interval time.Duration, fn func(context.Context) error) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := fn(ctx); err != nil && ctx.Err() == nil {
			log.Error("background job failed", "job", name, "err", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}
