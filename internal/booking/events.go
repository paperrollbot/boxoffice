package booking

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"

	"github.com/paperrollbot/boxoffice/internal/outbox"
	"github.com/paperrollbot/boxoffice/internal/payment"
)

// Topics this package publishes through the outbox.
const (
	TopicBookingConfirmed = "booking.confirmed"
	TopicRefundRequested  = "payment.refund_requested"
)

// BookingConfirmed is published once a booking is paid and saved.
type BookingConfirmed struct {
	BookingID   uuid.UUID `json:"booking_id"`
	CustomerID  string    `json:"customer_id"`
	EventID     int64     `json:"event_id"`
	SeatIDs     []int64   `json:"seat_ids"`
	TotalSatang int64     `json:"total_satang"`
}

// RefundRequested is published when a customer was charged but could not get
// the seats. See Service.Checkout.
type RefundRequested struct {
	ChargeID     string    `json:"charge_id"`
	HoldID       uuid.UUID `json:"hold_id"`
	AmountSatang int64     `json:"amount_satang"`
	Reason       string    `json:"reason"`
}

// RefundHandler delivers RefundRequested messages to the payment provider.
//
// The outbox may deliver a message more than once. The idempotency key is
// derived from the charge, so a repeated delivery can never refund twice.
func RefundHandler(payments Payments) outbox.Handler {
	return func(ctx context.Context, msg outbox.Message) error {
		var refund RefundRequested
		if err := json.Unmarshal(msg.Payload, &refund); err != nil {
			return fmt.Errorf("decode refund request: %w", err)
		}
		return payments.Refund(ctx, payment.RefundRequest{
			IdempotencyKey: "refund:" + refund.ChargeID,
			ChargeID:       refund.ChargeID,
		})
	}
}
