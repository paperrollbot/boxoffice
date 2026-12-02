// Package notify tells customers what happened to their orders.
package notify

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/paperrollbot/boxoffice/internal/booking"
	"github.com/paperrollbot/boxoffice/internal/outbox"
)

// Notification is a message for one customer.
type Notification struct {
	// IdempotencyKey lets the receiving side drop duplicates. The outbox
	// delivers at least once, so the same notification can arrive twice.
	IdempotencyKey string
	CustomerID     string
	Template       string
	Data           any
}

// Sender delivers notifications. In production this is a separate
// notification service that knows each customer's email address and channel
// preferences. This service only says what happened and to whom.
type Sender interface {
	Send(ctx context.Context, n Notification) error
}

// LogSender writes notifications to the log. Used in local development.
type LogSender struct {
	Log *slog.Logger
}

// Send logs n.
func (s LogSender) Send(_ context.Context, n Notification) error {
	s.Log.Info("notification sent",
		"template", n.Template, "customer_id", n.CustomerID, "idempotency_key", n.IdempotencyKey, "data", n.Data)
	return nil
}

// BookingConfirmedHandler sends the "your tickets are booked" notification.
func BookingConfirmedHandler(sender Sender) outbox.Handler {
	return func(ctx context.Context, msg outbox.Message) error {
		var confirmed booking.BookingConfirmed
		if err := json.Unmarshal(msg.Payload, &confirmed); err != nil {
			return fmt.Errorf("decode booking.confirmed: %w", err)
		}
		return sender.Send(ctx, Notification{
			IdempotencyKey: fmt.Sprintf("outbox-%d", msg.ID),
			CustomerID:     confirmed.CustomerID,
			Template:       "booking_confirmed",
			Data:           confirmed,
		})
	}
}
