// Package booking reserves seats and turns paid reservations into bookings.
//
// The lifecycle of a purchase:
//
//  1. HoldSeats locks the chosen seats for one customer for a few minutes.
//  2. Checkout charges the customer's card and confirms the hold as a booking.
//  3. If the customer walks away, ExpireStaleHolds puts the seats back on sale.
package booking

import (
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// HoldStatus is where a hold is in its lifecycle.
type HoldStatus string

const (
	HoldActive    HoldStatus = "active"    // seats reserved, waiting for payment
	HoldConfirmed HoldStatus = "confirmed" // paid; a booking exists
	HoldExpired   HoldStatus = "expired"   // not paid in time; seats released
	HoldReleased  HoldStatus = "released"  // cancelled by the customer; seats released
)

// Hold is a temporary reservation of seats.
type Hold struct {
	ID          uuid.UUID
	EventID     int64
	CustomerID  string
	Status      HoldStatus
	SeatIDs     []int64
	TotalSatang int64
	ExpiresAt   time.Time
}

// Booking is a paid, confirmed purchase.
type Booking struct {
	ID          uuid.UUID
	HoldID      uuid.UUID
	EventID     int64
	CustomerID  string
	SeatIDs     []int64
	TotalSatang int64
	ChargeID    string
	CreatedAt   time.Time
}

var (
	// ErrInvalidSelection means the requested seats break a business rule,
	// such as too many seats in one hold.
	ErrInvalidSelection = errors.New("invalid seat selection")
	// ErrSeatNotFound means a requested seat does not exist for the event.
	ErrSeatNotFound = errors.New("seat not found for this event")
	// ErrHoldNotFound means the hold does not exist or belongs to someone
	// else. The two cases share one error so a hold ID cannot be probed.
	ErrHoldNotFound = errors.New("hold not found")
	// ErrHoldNotActive means the hold has ended: it expired or was released,
	// so it can no longer be paid for, or it was paid, so it can no longer be
	// released.
	ErrHoldNotActive = errors.New("hold is no longer active")
	// ErrBookingNotFound means the booking does not exist or belongs to
	// someone else.
	ErrBookingNotFound = errors.New("booking not found")
)

// SeatsUnavailableError lists the seats someone else got first, so the client
// can grey them out and let the customer choose again.
type SeatsUnavailableError struct {
	SeatIDs []int64
}

func (e *SeatsUnavailableError) Error() string {
	return fmt.Sprintf("seats no longer available: %v", e.SeatIDs)
}
