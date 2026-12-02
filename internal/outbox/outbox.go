// Package outbox implements the transactional outbox pattern.
//
// The problem: after a booking commits we must send a confirmation, and if a
// hold expires mid-payment we must issue a refund. Doing those calls right
// after the commit is not safe. If the process crashes between the commit and
// the call, the message is lost. Sending before the commit is worse, because
// the commit may still fail.
//
// The fix: write the message into an outbox table inside the same database
// transaction as the business change. Either both are saved or neither is. A
// relay then delivers saved messages and retries until they succeed. Delivery
// is at-least-once, so handlers must be idempotent.
package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Message is a saved outbox message.
type Message struct {
	ID       int64
	Topic    string
	Payload  json.RawMessage
	Attempts int
}

// Handler delivers one message. A nil error marks the message published; an
// error schedules a retry. Handlers may see the same message more than once.
type Handler func(ctx context.Context, msg Message) error

// Enqueue saves a message in the caller's transaction. It is committed or
// rolled back together with the change it describes.
func Enqueue(ctx context.Context, tx pgx.Tx, topic string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode %s payload: %w", topic, err)
	}
	_, err = tx.Exec(ctx, "INSERT INTO outbox_messages (topic, payload) VALUES ($1, $2)", topic, body)
	if err != nil {
		return fmt.Errorf("enqueue %s: %w", topic, err)
	}
	return nil
}

// RelayOptions configures a Relay.
type RelayOptions struct {
	BatchSize      int
	MaxAttempts    int           // after this many failures a message is marked dead
	HandlerTimeout time.Duration // bounds a single delivery
	Now            func() time.Time
}

// Relay delivers pending messages to the handler registered for their topic.
//
// Several instances can run a relay at the same time. Each batch is claimed
// with FOR UPDATE SKIP LOCKED, so instances split the work instead of
// delivering the same message twice or queueing behind each other's locks.
type Relay struct {
	pool     *pgxpool.Pool
	handlers map[string]Handler
	opts     RelayOptions
	log      *slog.Logger
}

// NewRelay returns a Relay that routes each topic to its handler.
func NewRelay(pool *pgxpool.Pool, handlers map[string]Handler, opts RelayOptions, log *slog.Logger) *Relay {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &Relay{pool: pool, handlers: handlers, opts: opts, log: log}
}

// ProcessBatch delivers up to one batch of due messages and returns how many
// it handled, successfully or not.
//
// The claimed rows stay locked until the batch's transaction ends, which
// includes the time spent in handlers. That keeps the code simple and is fine
// for small batches with bounded handler timeouts.
func (r *Relay) ProcessBatch(ctx context.Context) (int, error) {
	var handled int
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT id, topic, payload, attempts
			FROM outbox_messages
			WHERE status = 'pending' AND available_at <= $1
			ORDER BY id
			LIMIT $2
			FOR UPDATE SKIP LOCKED`,
			r.opts.Now(), r.opts.BatchSize)
		if err != nil {
			return fmt.Errorf("claim messages: %w", err)
		}
		messages, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Message])
		if err != nil {
			return fmt.Errorf("read messages: %w", err)
		}

		for _, msg := range messages {
			if err := r.deliver(ctx, tx, msg); err != nil {
				return err
			}
			handled++
		}
		return nil
	})
	return handled, err
}

func (r *Relay) deliver(ctx context.Context, tx pgx.Tx, msg Message) error {
	handleErr := r.handle(ctx, msg)
	if handleErr == nil {
		_, err := tx.Exec(ctx,
			"UPDATE outbox_messages SET status = 'published', published_at = $2, attempts = attempts + 1 WHERE id = $1",
			msg.ID, r.opts.Now())
		return err
	}

	attempts := msg.Attempts + 1
	status := "pending"
	if attempts >= r.opts.MaxAttempts {
		// Parked for a human. Dead messages stay in the table so they can be
		// inspected and re-driven by setting status back to 'pending'.
		status = "dead"
		r.log.Error("outbox message is dead after too many attempts",
			"message_id", msg.ID, "topic", msg.Topic, "attempts", attempts, "err", handleErr)
	} else {
		r.log.Warn("outbox delivery failed, will retry",
			"message_id", msg.ID, "topic", msg.Topic, "attempts", attempts, "err", handleErr)
	}

	_, err := tx.Exec(ctx, `
		UPDATE outbox_messages
		SET status = $2, attempts = $3, last_error = $4, available_at = $5
		WHERE id = $1`,
		msg.ID, status, attempts, handleErr.Error(), r.opts.Now().Add(retryDelay(attempts)))
	return err
}

func (r *Relay) handle(ctx context.Context, msg Message) error {
	handler, ok := r.handlers[msg.Topic]
	if !ok {
		return fmt.Errorf("no handler registered for topic %q", msg.Topic)
	}
	ctx, cancel := context.WithTimeout(ctx, r.opts.HandlerTimeout)
	defer cancel()
	return handler(ctx, msg)
}

// retryDelay grows with each failure: 2s, 4s, 8s ... capped at 5 minutes.
func retryDelay(attempts int) time.Duration {
	const maxDelay = 5 * time.Minute
	delay := time.Second << attempts
	if delay <= 0 || delay > maxDelay {
		return maxDelay
	}
	return delay
}
