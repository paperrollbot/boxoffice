package httpapi

import (
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/paperrollbot/boxoffice/internal/booking"
	"github.com/paperrollbot/boxoffice/internal/catalog"
)

type api struct {
	bookings     *booking.Service
	catalog      *catalog.Store
	availability *catalog.AvailabilityCache
	log          *slog.Logger
}

func (a *api) getAvailability(w http.ResponseWriter, r *http.Request) {
	eventID, ok := pathInt64(w, r, "eventID")
	if !ok {
		return
	}
	availability, err := a.availability.Get(r.Context(), eventID)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	// Our cache already serves counts up to a second old. Saying so lets a
	// CDN in front of us absorb the same load.
	w.Header().Set("Cache-Control", "public, max-age=1")
	writeJSON(w, http.StatusOK, availability)
}

func (a *api) listSeats(w http.ResponseWriter, r *http.Request) {
	eventID, ok := pathInt64(w, r, "eventID")
	if !ok {
		return
	}
	seats, err := a.catalog.Seats(r.Context(), eventID, r.URL.Query().Get("section"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"seats": seats})
}

type holdResponse struct {
	ID          uuid.UUID `json:"id"`
	EventID     int64     `json:"event_id"`
	SeatIDs     []int64   `json:"seat_ids"`
	TotalSatang int64     `json:"total_satang"`
	ExpiresAt   time.Time `json:"expires_at"`
}

func (a *api) createHold(w http.ResponseWriter, r *http.Request) {
	var req struct {
		EventID int64   `json:"event_id"`
		SeatIDs []int64 `json:"seat_ids"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}

	hold, err := a.bookings.HoldSeats(r.Context(), customerFrom(r.Context()), req.EventID, req.SeatIDs)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, holdResponse{
		ID:          hold.ID,
		EventID:     hold.EventID,
		SeatIDs:     hold.SeatIDs,
		TotalSatang: hold.TotalSatang,
		ExpiresAt:   hold.ExpiresAt,
	})
}

func (a *api) releaseHold(w http.ResponseWriter, r *http.Request) {
	holdID, ok := pathUUID(w, r, "holdID")
	if !ok {
		return
	}
	if err := a.bookings.ReleaseHold(r.Context(), customerFrom(r.Context()), holdID); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type bookingResponse struct {
	ID          uuid.UUID `json:"id"`
	HoldID      uuid.UUID `json:"hold_id"`
	EventID     int64     `json:"event_id"`
	SeatIDs     []int64   `json:"seat_ids"`
	TotalSatang int64     `json:"total_satang"`
	CreatedAt   time.Time `json:"created_at"`
}

func newBookingResponse(b booking.Booking) bookingResponse {
	return bookingResponse{
		ID:          b.ID,
		HoldID:      b.HoldID,
		EventID:     b.EventID,
		SeatIDs:     b.SeatIDs,
		TotalSatang: b.TotalSatang,
		CreatedAt:   b.CreatedAt,
	}
}

func (a *api) checkout(w http.ResponseWriter, r *http.Request) {
	holdID, ok := pathUUID(w, r, "holdID")
	if !ok {
		return
	}
	var req struct {
		CardToken string `json:"card_token"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.CardToken == "" {
		writeError(w, http.StatusUnprocessableEntity, "card_token_required", "card_token is required.")
		return
	}

	b, err := a.bookings.Checkout(r.Context(), customerFrom(r.Context()), holdID, req.CardToken)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, newBookingResponse(b))
}

func (a *api) getBooking(w http.ResponseWriter, r *http.Request) {
	bookingID, ok := pathUUID(w, r, "bookingID")
	if !ok {
		return
	}
	b, err := a.bookings.GetBooking(r.Context(), customerFrom(r.Context()), bookingID)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, newBookingResponse(b))
}

// An ID that does not parse cannot name anything that exists, so it is a 404.

func pathInt64(w http.ResponseWriter, r *http.Request, name string) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue(name), 10, 64)
	if err != nil {
		writeError(w, http.StatusNotFound, "not_found", "No such "+name+".")
		return 0, false
	}
	return id, true
}

func pathUUID(w http.ResponseWriter, r *http.Request, name string) (uuid.UUID, bool) {
	id, err := uuid.Parse(r.PathValue(name))
	if err != nil {
		writeError(w, http.StatusNotFound, "not_found", "No such "+name+".")
		return uuid.UUID{}, false
	}
	return id, true
}
