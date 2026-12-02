// Package httpapi is the public JSON API of the booking service.
package httpapi

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/paperrollbot/boxoffice/internal/booking"
	"github.com/paperrollbot/boxoffice/internal/catalog"
	"github.com/paperrollbot/boxoffice/internal/requestid"
)

// Deps are what the API needs to serve requests.
type Deps struct {
	Bookings     *booking.Service
	Catalog      *catalog.Store
	Availability *catalog.AvailabilityCache
	Idempotency  *Idempotency
	RateLimiter  *RateLimiter
	// Ready reports whether this instance should receive traffic.
	Ready func(context.Context) error
	Log   *slog.Logger
}

// NewHandler returns the API's HTTP handler.
func NewHandler(d Deps) http.Handler {
	a := &api{
		bookings:     d.Bookings,
		catalog:      d.Catalog,
		availability: d.Availability,
		log:          d.Log,
	}
	mux := http.NewServeMux()

	// Liveness: the process is up. Readiness: it can serve traffic right now.
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := d.Ready(r.Context()); err != nil {
			writeError(w, http.StatusServiceUnavailable, "not_ready", err.Error())
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	// Reads are public and served from a short-lived cache.
	mux.HandleFunc("GET /v1/events/{eventID}/availability", a.getAvailability)
	mux.HandleFunc("GET /v1/events/{eventID}/seats", a.listSeats)

	// Holding seats and paying are what bots hammer and what clients retry,
	// so they are rate limited per customer and made idempotent.
	guarded := func(h http.HandlerFunc) http.Handler {
		return requireCustomer(d.RateLimiter.Middleware(d.Idempotency.Middleware(h)))
	}
	mux.Handle("POST /v1/holds", guarded(a.createHold))
	mux.Handle("POST /v1/holds/{holdID}/checkout", guarded(a.checkout))
	mux.Handle("DELETE /v1/holds/{holdID}", requireCustomer(http.HandlerFunc(a.releaseHold)))
	mux.Handle("GET /v1/bookings/{bookingID}", requireCustomer(http.HandlerFunc(a.getBooking)))

	var h http.Handler = mux
	h = recoverPanics(d.Log, h)
	h = accessLog(d.Log, h)
	h = requestid.Middleware(h)
	return h
}
