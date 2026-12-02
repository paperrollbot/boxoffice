package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/paperrollbot/boxoffice/internal/booking"
	"github.com/paperrollbot/boxoffice/internal/catalog"
	"github.com/paperrollbot/boxoffice/internal/payment"
)

// maxBodyBytes caps request bodies. Ours are tiny; a large body is a mistake
// or an attack.
const maxBodyBytes = 64 << 10

type errorBody struct {
	Error apiError `json:"error"`
}

// apiError is the shape of every error response. Code is stable and meant for
// programs; Message is meant for people and may change.
type apiError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Details any    `json:"details,omitempty"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, errorBody{Error: apiError{Code: code, Message: message}})
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "The request body is not valid JSON for this endpoint: "+err.Error())
		return false
	}
	return true
}

// fail turns an error from the domain into an HTTP response. It is the one
// place that knows about both, so handlers stay short and status codes stay
// consistent across endpoints.
func (a *api) fail(w http.ResponseWriter, r *http.Request, err error) {
	var unavailable *booking.SeatsUnavailableError
	switch {
	case errors.As(err, &unavailable):
		writeJSON(w, http.StatusConflict, errorBody{Error: apiError{
			Code:    "seats_unavailable",
			Message: "Some of these seats were just taken. Please choose again.",
			Details: map[string]any{"seat_ids": unavailable.SeatIDs},
		}})
	case errors.Is(err, booking.ErrInvalidSelection):
		writeError(w, http.StatusUnprocessableEntity, "invalid_selection", err.Error())
	case errors.Is(err, booking.ErrSeatNotFound):
		writeError(w, http.StatusUnprocessableEntity, "seat_not_found", err.Error())
	case errors.Is(err, booking.ErrHoldNotActive):
		writeError(w, http.StatusConflict, "hold_not_active", "This reservation has ended. Please choose your seats again.")
	case errors.Is(err, booking.ErrHoldNotFound):
		writeError(w, http.StatusNotFound, "hold_not_found", err.Error())
	case errors.Is(err, booking.ErrBookingNotFound):
		writeError(w, http.StatusNotFound, "booking_not_found", err.Error())
	case errors.Is(err, catalog.ErrEventNotFound):
		writeError(w, http.StatusNotFound, "event_not_found", err.Error())
	case errors.Is(err, payment.ErrCardDeclined):
		writeError(w, http.StatusPaymentRequired, "card_declined", "Your card was declined. Your seats are still reserved; try another card.")
	case errors.Is(err, payment.ErrUnavailable):
		// Not our bug, but someone will be asked about it: keep the cause.
		a.log.WarnContext(r.Context(), "payment provider unavailable", "err", err)
		w.Header().Set("Retry-After", "5")
		writeError(w, http.StatusServiceUnavailable, "payment_unavailable", "Payments are temporarily unavailable. Your seats are still reserved; please retry shortly.")
	default:
		a.log.ErrorContext(r.Context(), "request failed", "method", r.Method, "path", r.URL.Path, "err", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "Something went wrong on our side. Please try again.")
	}
}
