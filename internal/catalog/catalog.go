// Package catalog serves read-only event information: the event page with
// seat availability per section, and the seat map.
package catalog

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrEventNotFound means no event has the requested ID.
var ErrEventNotFound = errors.New("event not found")

// Event is something people buy tickets for.
type Event struct {
	ID       int64     `json:"id"`
	Name     string    `json:"name"`
	Venue    string    `json:"venue"`
	StartsAt time.Time `json:"starts_at"`
}

// Section summarises one price zone of the venue.
type Section struct {
	Name        string `json:"name"`
	PriceSatang int64  `json:"price_satang"`
	Available   int    `json:"available"`
	Total       int    `json:"total"`
}

// Availability is what the event page shows.
type Availability struct {
	Event    Event     `json:"event"`
	Sections []Section `json:"sections"`
	AsOf     time.Time `json:"as_of"`
}

// Seat is one seat on the seat map.
type Seat struct {
	ID          int64  `json:"id"`
	Section     string `json:"section"`
	Row         string `json:"row"`
	Number      int    `json:"number"`
	PriceSatang int64  `json:"price_satang"`
	Status      string `json:"status"`
}

// Store reads the catalog from PostgreSQL.
type Store struct {
	pool *pgxpool.Pool
}

// NewStore returns a Store.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// Availability counts free seats per section.
func (s *Store) Availability(ctx context.Context, eventID int64) (Availability, error) {
	event, err := s.event(ctx, eventID)
	if err != nil {
		return Availability{}, err
	}

	rows, err := s.pool.Query(ctx, `
		SELECT section, price_satang,
		       count(*) FILTER (WHERE status = 'available'),
		       count(*)
		FROM seats
		WHERE event_id = $1
		GROUP BY section, price_satang
		ORDER BY section`, eventID)
	if err != nil {
		return Availability{}, err
	}
	sections, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Section])
	if err != nil {
		return Availability{}, err
	}
	return Availability{Event: event, Sections: sections, AsOf: time.Now()}, nil
}

// Seats returns the seat map of an event, optionally for one section only.
func (s *Store) Seats(ctx context.Context, eventID int64, section string) ([]Seat, error) {
	if _, err := s.event(ctx, eventID); err != nil {
		return nil, err
	}

	rows, err := s.pool.Query(ctx, `
		SELECT id, section, row_label, seat_number, price_satang, status
		FROM seats
		WHERE event_id = $1 AND ($2 = '' OR section = $2)
		ORDER BY section, row_label, seat_number`, eventID, section)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Seat])
}

func (s *Store) event(ctx context.Context, id int64) (Event, error) {
	e := Event{ID: id}
	err := s.pool.QueryRow(ctx,
		"SELECT name, venue, starts_at FROM events WHERE id = $1", id,
	).Scan(&e.Name, &e.Venue, &e.StartsAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Event{}, ErrEventNotFound
	}
	return e, err
}
