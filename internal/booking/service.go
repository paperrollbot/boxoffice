package booking

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paperrollbot/boxoffice/internal/payment"
)

// Payments is the part of the payment provider that bookings need.
type Payments interface {
	Charge(ctx context.Context, req payment.ChargeRequest) (payment.Charge, error)
	Refund(ctx context.Context, req payment.RefundRequest) error
}

// Options configures a Service.
type Options struct {
	HoldTTL         time.Duration // how long seats stay reserved while the customer pays
	MaxSeatsPerHold int           // stops one customer from reserving a whole section
	ReapBatchSize   int           // holds expired per transaction by ExpireStaleHolds
	Now             func() time.Time
}

// Service holds the booking rules.
type Service struct {
	store    *store
	payments Payments
	opts     Options
	log      *slog.Logger
}

// NewService returns a Service.
func NewService(pool *pgxpool.Pool, payments Payments, opts Options, log *slog.Logger) *Service {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &Service{store: &store{pool: pool}, payments: payments, opts: opts, log: log}
}

// HoldSeats reserves seats for a customer for HoldTTL. Either every seat is
// reserved or none is. When some are taken, the returned
// *SeatsUnavailableError says which.
func (s *Service) HoldSeats(ctx context.Context, customerID string, eventID int64, seatIDs []int64) (Hold, error) {
	seatIDs, err := s.checkSelection(seatIDs)
	if err != nil {
		return Hold{}, err
	}

	now := s.opts.Now()
	return s.store.createHold(ctx, Hold{
		ID:         uuid.New(),
		EventID:    eventID,
		CustomerID: customerID,
		SeatIDs:    seatIDs,
		ExpiresAt:  now.Add(s.opts.HoldTTL),
	}, now)
}

// checkSelection enforces the seat limits and returns the seat IDs sorted,
// which is the order the store locks them in.
func (s *Service) checkSelection(seatIDs []int64) ([]int64, error) {
	switch {
	case len(seatIDs) == 0:
		return nil, fmt.Errorf("%w: choose at least one seat", ErrInvalidSelection)
	case len(seatIDs) > s.opts.MaxSeatsPerHold:
		return nil, fmt.Errorf("%w: at most %d seats per order", ErrInvalidSelection, s.opts.MaxSeatsPerHold)
	}

	sorted := slices.Sorted(slices.Values(seatIDs))
	if len(slices.Compact(slices.Clone(sorted))) != len(sorted) {
		return nil, fmt.Errorf("%w: a seat was chosen more than once", ErrInvalidSelection)
	}
	return sorted, nil
}

// ReleaseHold cancels a customer's hold and puts the seats back on sale.
// Releasing a hold that already ended is a no-op, so a client can safely
// retry it. A paid hold cannot be released.
func (s *Service) ReleaseHold(ctx context.Context, customerID string, holdID uuid.UUID) error {
	hold, err := s.ownedHold(ctx, customerID, holdID)
	if err != nil {
		return err
	}
	switch hold.Status {
	case HoldReleased, HoldExpired:
		return nil
	case HoldConfirmed:
		return ErrHoldNotActive
	}
	return s.store.releaseHold(ctx, holdID, customerID, s.opts.Now())
}

// Checkout charges the customer and turns the hold into a booking.
//
// It is safe to call any number of times for the same hold, including
// concurrently, as happens when a customer double-clicks "Pay" or a mobile
// client retries after a timeout. Every call returns the same booking and the
// card is charged once.
func (s *Service) Checkout(ctx context.Context, customerID string, holdID uuid.UUID, cardToken string) (Booking, error) {
	hold, err := s.ownedHold(ctx, customerID, holdID)
	if err != nil {
		return Booking{}, err
	}

	switch {
	case hold.Status == HoldConfirmed:
		return s.store.getBookingForHold(ctx, hold.ID)
	case hold.Status != HoldActive, !s.opts.Now().Before(hold.ExpiresAt):
		return Booking{}, ErrHoldNotActive
	}

	charge, err := s.payments.Charge(ctx, payment.ChargeRequest{
		IdempotencyKey: chargeKey(hold.ID, cardToken),
		AmountSatang:   hold.TotalSatang,
		CardToken:      cardToken,
	})
	if err != nil {
		return Booking{}, fmt.Errorf("charge card: %w", err)
	}

	booking, err := s.store.confirmHold(ctx, hold, charge, s.opts.Now())
	switch {
	case errors.Is(err, errHoldLost):
		// The hold ran out (or was cancelled) while the card was being
		// charged, and its seats may already be someone else's. We cannot
		// deliver the seats, so the money goes back.
		return Booking{}, s.refund(ctx, hold, charge, "hold lost during payment", ErrHoldNotActive)
	case err != nil:
		return Booking{}, err
	case booking.ChargeID != charge.ID:
		// Two checkouts with different cards raced, and the other one
		// confirmed first. This charge paid for nothing.
		return booking, s.refund(ctx, hold, charge, "duplicate payment for a confirmed hold", nil)
	}
	return booking, nil
}

// refund queues a refund of charge and returns result. The refund goes through
// the outbox, so it is retried until the provider accepts it, even if this
// process dies right after.
func (s *Service) refund(ctx context.Context, hold Hold, charge payment.Charge, reason string, result error) error {
	s.log.WarnContext(ctx, "refunding charge", "hold_id", hold.ID, "charge_id", charge.ID, "reason", reason)
	err := s.store.requestRefund(ctx, RefundRequested{
		ChargeID:     charge.ID,
		HoldID:       hold.ID,
		AmountSatang: charge.AmountSatang,
		Reason:       reason,
	})
	if err != nil {
		return fmt.Errorf("queue refund of charge %s: %w", charge.ID, err)
	}
	return result
}

// chargeKey is the idempotency key sent to the payment provider.
//
// It is derived from the hold and the card. Repeating the same payment (double
// click, network retry) reuses the key, so the provider returns the original
// charge instead of taking money again. Paying with a different card after a
// decline is a genuinely new payment and gets a new key.
func chargeKey(holdID uuid.UUID, cardToken string) string {
	card := sha256.Sum256([]byte(cardToken))
	return "checkout:" + holdID.String() + ":" + hex.EncodeToString(card[:8])
}

// GetBooking returns one of the customer's bookings.
func (s *Service) GetBooking(ctx context.Context, customerID string, bookingID uuid.UUID) (Booking, error) {
	b, err := s.store.getBooking(ctx, bookingID)
	if err != nil {
		return Booking{}, err
	}
	if b.CustomerID != customerID {
		return Booking{}, ErrBookingNotFound
	}
	return b, nil
}

// ExpireStaleHolds puts the seats of every unpaid, expired hold back on sale
// and returns how many holds it expired. It runs periodically in the
// background.
func (s *Service) ExpireStaleHolds(ctx context.Context) (int, error) {
	total := 0
	for {
		n, err := s.store.expireHolds(ctx, s.opts.Now(), s.opts.ReapBatchSize)
		total += n
		// Small batches keep each transaction short, so the reaper never
		// holds locks long enough to slow down customers booking seats.
		if err != nil || n < s.opts.ReapBatchSize {
			return total, err
		}
	}
}

func (s *Service) ownedHold(ctx context.Context, customerID string, holdID uuid.UUID) (Hold, error) {
	hold, err := s.store.getHold(ctx, holdID)
	if err != nil {
		return Hold{}, err
	}
	if hold.CustomerID != customerID {
		return Hold{}, ErrHoldNotFound
	}
	return hold, nil
}
