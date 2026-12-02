package booking

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paperrollbot/boxoffice/internal/outbox"
	"github.com/paperrollbot/boxoffice/internal/payment"
)

// store holds the SQL. Business rules live in Service.
//
// Lock order: every transaction that touches both tables locks holds before
// seats. CreateHold only locks seats (the hold it inserts is new), so no two
// transactions can wait on each other in a cycle.
type store struct {
	pool *pgxpool.Pool
}

// errHoldLost means the hold stopped being active while the customer was
// paying for it: the reaper expired it, or the customer released it.
var errHoldLost = errors.New("hold is no longer active")

// createHold reserves seats for a new hold, all or nothing.
//
// seatIDs must be sorted. Locking rows in one global order is what prevents
// deadlocks: two customers asking for seats {7, 8} and {8, 7} both lock 7
// first, so one simply waits for the other instead of each holding the seat
// the other needs.
func (s *store) createHold(ctx context.Context, h Hold, now time.Time) (Hold, error) {
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// FOR UPDATE makes concurrent requests for the same seat queue up.
		// The second one sees the seat as 'held' once the first commits.
		rows, err := tx.Query(ctx, `
			SELECT id, status, price_satang
			FROM seats
			WHERE event_id = $1 AND id = ANY($2)
			ORDER BY id
			FOR UPDATE`,
			h.EventID, h.SeatIDs)
		if err != nil {
			return fmt.Errorf("lock seats: %w", err)
		}

		var taken []int64
		var found int
		var total int64
		var (
			id     int64
			status string
			price  int64
		)
		_, err = pgx.ForEachRow(rows, []any{&id, &status, &price}, func() error {
			found++
			total += price
			if status != "available" {
				taken = append(taken, id)
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("read seats: %w", err)
		}
		if found != len(h.SeatIDs) {
			return ErrSeatNotFound
		}
		if len(taken) > 0 {
			return &SeatsUnavailableError{SeatIDs: taken}
		}

		h.Status = HoldActive
		h.TotalSatang = total
		_, err = tx.Exec(ctx, `
			INSERT INTO holds (id, event_id, customer_id, status, total_satang, expires_at, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $7)`,
			h.ID, h.EventID, h.CustomerID, h.Status, h.TotalSatang, h.ExpiresAt, now)
		if err != nil {
			return fmt.Errorf("insert hold: %w", err)
		}

		_, err = tx.Exec(ctx,
			"UPDATE seats SET status = 'held', hold_id = $1 WHERE id = ANY($2)",
			h.ID, h.SeatIDs)
		if err != nil {
			return fmt.Errorf("mark seats held: %w", err)
		}
		return nil
	})
	return h, err
}

// getHold loads a hold. SeatIDs is left empty: once a hold expires its seats
// belong to nobody, so the seats table is the only source of truth for them.
func (s *store) getHold(ctx context.Context, id uuid.UUID) (Hold, error) {
	h := Hold{ID: id}
	err := s.pool.QueryRow(ctx, `
		SELECT event_id, customer_id, status, total_satang, expires_at
		FROM holds WHERE id = $1`, id,
	).Scan(&h.EventID, &h.CustomerID, &h.Status, &h.TotalSatang, &h.ExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Hold{}, ErrHoldNotFound
	}
	return h, err
}

// releaseHold cancels an active hold and puts its seats back on sale.
func (s *store) releaseHold(ctx context.Context, id uuid.UUID, customerID string, now time.Time) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE holds SET status = 'released', updated_at = $3
			WHERE id = $1 AND customer_id = $2 AND status = 'active'`,
			id, customerID, now)
		if err != nil {
			return fmt.Errorf("release hold: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrHoldNotActive
		}
		return freeSeats(ctx, tx, []uuid.UUID{id})
	})
}

// confirmHold turns a paid hold into a booking, in one transaction with the
// outbox message that announces it.
//
// If the hold is already confirmed, an earlier request for the same checkout
// won the race. The payment provider deduplicated the charge by hold, so that
// booking is the answer to this request too.
func (s *store) confirmHold(ctx context.Context, hold Hold, charge payment.Charge, now time.Time) (Booking, error) {
	var b Booking
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE holds SET status = 'confirmed', updated_at = $2
			WHERE id = $1 AND status = 'active'`,
			hold.ID, now)
		if err != nil {
			return fmt.Errorf("confirm hold: %w", err)
		}
		if tag.RowsAffected() == 0 {
			b, err = getBookingByHold(ctx, tx, hold.ID)
			if errors.Is(err, ErrBookingNotFound) {
				return errHoldLost
			}
			return err
		}

		rows, err := tx.Query(ctx,
			"UPDATE seats SET status = 'sold' WHERE hold_id = $1 RETURNING id", hold.ID)
		if err != nil {
			return fmt.Errorf("mark seats sold: %w", err)
		}
		seatIDs, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		if err != nil {
			return fmt.Errorf("mark seats sold: %w", err)
		}
		slices.Sort(seatIDs)

		b = Booking{
			ID:          uuid.New(),
			HoldID:      hold.ID,
			EventID:     hold.EventID,
			CustomerID:  hold.CustomerID,
			SeatIDs:     seatIDs,
			TotalSatang: hold.TotalSatang,
			ChargeID:    charge.ID,
			CreatedAt:   now,
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO bookings (id, hold_id, event_id, customer_id, total_satang, charge_id, created_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			b.ID, b.HoldID, b.EventID, b.CustomerID, b.TotalSatang, b.ChargeID, b.CreatedAt)
		if err != nil {
			return fmt.Errorf("insert booking: %w", err)
		}

		return outbox.Enqueue(ctx, tx, TopicBookingConfirmed, BookingConfirmed{
			BookingID:   b.ID,
			CustomerID:  b.CustomerID,
			EventID:     b.EventID,
			SeatIDs:     b.SeatIDs,
			TotalSatang: b.TotalSatang,
		})
	})
	return b, err
}

// requestRefund saves a refund request for the outbox relay to deliver.
func (s *store) requestRefund(ctx context.Context, refund RefundRequested) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		return outbox.Enqueue(ctx, tx, TopicRefundRequested, refund)
	})
}

// A booking never changes once written, so reads need no transaction.
func (s *store) getBooking(ctx context.Context, id uuid.UUID) (Booking, error) {
	var holdID uuid.UUID
	err := s.pool.QueryRow(ctx, "SELECT hold_id FROM bookings WHERE id = $1", id).Scan(&holdID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Booking{}, ErrBookingNotFound
	}
	if err != nil {
		return Booking{}, err
	}
	return getBookingByHold(ctx, s.pool, holdID)
}

func (s *store) getBookingForHold(ctx context.Context, holdID uuid.UUID) (Booking, error) {
	return getBookingByHold(ctx, s.pool, holdID)
}

// querier is satisfied by both *pgxpool.Pool and pgx.Tx.
type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func getBookingByHold(ctx context.Context, q querier, holdID uuid.UUID) (Booking, error) {
	b := Booking{HoldID: holdID}
	err := q.QueryRow(ctx, `
		SELECT id, event_id, customer_id, total_satang, charge_id, created_at
		FROM bookings WHERE hold_id = $1`, holdID,
	).Scan(&b.ID, &b.EventID, &b.CustomerID, &b.TotalSatang, &b.ChargeID, &b.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Booking{}, ErrBookingNotFound
	}
	if err != nil {
		return Booking{}, err
	}

	rows, err := q.Query(ctx, "SELECT id FROM seats WHERE hold_id = $1 ORDER BY id", holdID)
	if err != nil {
		return Booking{}, err
	}
	b.SeatIDs, err = pgx.CollectRows(rows, pgx.RowTo[int64])
	return b, err
}

// expireHolds expires up to limit holds whose time ran out and frees their
// seats. It returns how many holds it expired.
//
// SKIP LOCKED lets several instances reap at once without blocking on each
// other, and without blocking on a checkout that has the hold locked. That
// hold is skipped now and picked up on a later pass if it is still active.
func (s *store) expireHolds(ctx context.Context, now time.Time, limit int) (int, error) {
	var expired []uuid.UUID
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			WITH due AS (
				SELECT id FROM holds
				WHERE status = 'active' AND expires_at <= $1
				ORDER BY expires_at
				LIMIT $2
				FOR UPDATE SKIP LOCKED
			)
			UPDATE holds SET status = 'expired', updated_at = $1
			FROM due WHERE holds.id = due.id
			RETURNING holds.id`,
			now, limit)
		if err != nil {
			return fmt.Errorf("expire holds: %w", err)
		}
		expired, err = pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
		if err != nil {
			return fmt.Errorf("expire holds: %w", err)
		}
		if len(expired) == 0 {
			return nil
		}
		return freeSeats(ctx, tx, expired)
	})
	return len(expired), err
}

func freeSeats(ctx context.Context, tx pgx.Tx, holdIDs []uuid.UUID) error {
	_, err := tx.Exec(ctx, `
		UPDATE seats SET status = 'available', hold_id = NULL
		WHERE hold_id = ANY($1) AND status = 'held'`,
		holdIDs)
	if err != nil {
		return fmt.Errorf("free seats: %w", err)
	}
	return nil
}
