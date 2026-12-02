package booking_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paperrollbot/boxoffice/internal/booking"
	"github.com/paperrollbot/boxoffice/internal/outbox"
	"github.com/paperrollbot/boxoffice/internal/payment"
	"github.com/paperrollbot/boxoffice/internal/pgtest"
)

func TestMain(m *testing.M) { pgtest.Main(m) }

const (
	holdTTL   = 10 * time.Minute
	seatPrice = 250_000 // 2,500 THB
)

// --- fixtures ---------------------------------------------------------------

type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// fakePayments is an in-memory provider that deduplicates by idempotency key,
// like a real one.
type fakePayments struct {
	mu        sync.Mutex
	charges   map[string]payment.Charge
	refunds   []payment.RefundRequest
	duringPay func() // runs while a charge is in flight
}

func (p *fakePayments) Charge(_ context.Context, req payment.ChargeRequest) (payment.Charge, error) {
	if p.duringPay != nil {
		p.duringPay()
	}
	if req.CardToken == "tok_declined" {
		return payment.Charge{}, payment.ErrCardDeclined
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.charges == nil {
		p.charges = map[string]payment.Charge{}
	}
	c, ok := p.charges[req.IdempotencyKey]
	if !ok {
		c = payment.Charge{ID: "ch_" + uuid.NewString(), AmountSatang: req.AmountSatang}
		p.charges[req.IdempotencyKey] = c
	}
	return c, nil
}

func (p *fakePayments) Refund(_ context.Context, req payment.RefundRequest) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.refunds = append(p.refunds, req)
	return nil
}

func (p *fakePayments) chargeCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.charges)
}

type fixture struct {
	pool     *pgxpool.Pool
	svc      *booking.Service
	clock    *clock
	payments *fakePayments
	eventID  int64
	seatIDs  []int64
}

func setup(t *testing.T, seats int) *fixture {
	t.Helper()
	pool := pgtest.NewDB(t)
	f := &fixture{
		pool:     pool,
		clock:    &clock{now: time.Date(2027, 3, 1, 10, 0, 0, 0, time.UTC)},
		payments: &fakePayments{},
	}
	f.svc = booking.NewService(pool, f.payments, booking.Options{
		HoldTTL:         holdTTL,
		MaxSeatsPerHold: 6,
		ReapBatchSize:   2, // small, so tests cross batch boundaries
		Now:             f.clock.Now,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	f.eventID, f.seatIDs = seedEvent(t, pool, seats)
	return f
}

func seedEvent(t *testing.T, pool *pgxpool.Pool, seats int) (int64, []int64) {
	t.Helper()
	ctx := context.Background()
	var eventID int64
	err := pool.QueryRow(ctx, `
		INSERT INTO events (name, venue, starts_at)
		VALUES ('Test Concert', 'Test Arena', now() + interval '30 days')
		RETURNING id`).Scan(&eventID)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := pool.Query(ctx, `
		INSERT INTO seats (event_id, section, row_label, seat_number, price_satang)
		SELECT $1, 'A', 'A', n, $2 FROM generate_series(1, $3) AS n
		RETURNING id`, eventID, seatPrice, seats)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	return eventID, ids
}

func (f *fixture) count(t *testing.T, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := f.pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (f *fixture) hold(t *testing.T, customer string, seats ...int64) booking.Hold {
	t.Helper()
	h, err := f.svc.HoldSeats(context.Background(), customer, f.eventID, seats)
	if err != nil {
		t.Fatalf("HoldSeats(%v): %v", seats, err)
	}
	return h
}

// --- holding seats ------------------------------------------------------------

func TestHoldSeats_OnlyOneOfManyConcurrentRequestsForTheSameSeatsWins(t *testing.T) {
	f := setup(t, 10)
	wanted := []int64{f.seatIDs[3], f.seatIDs[4]}

	const customers = 100
	var wins, losses int
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := range customers {
		seats := slices.Clone(wanted)
		if i%2 == 0 {
			slices.Reverse(seats) // half ask in the opposite order: must not deadlock
		}
		wg.Go(func() {
			_, err := f.svc.HoldSeats(context.Background(), uuid.NewString(), f.eventID, seats)
			mu.Lock()
			defer mu.Unlock()
			var unavailable *booking.SeatsUnavailableError
			switch {
			case err == nil:
				wins++
			case errors.As(err, &unavailable):
				losses++
			default:
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
	wg.Wait()

	if wins != 1 || losses != customers-1 {
		t.Fatalf("wins=%d losses=%d, want exactly 1 winner", wins, losses)
	}
}

// A ticket rush: many customers grab random, overlapping seats at once. No
// seat may end up in two holds.
func TestHoldSeats_RushNeverOversells(t *testing.T) {
	f := setup(t, 30)

	var mu sync.Mutex
	owner := map[int64]uuid.UUID{} // seat -> hold that won it
	var wg sync.WaitGroup
	for range 300 {
		wg.Go(func() {
			seats := randomSeats(f.seatIDs, 1+rand.IntN(4))
			h, err := f.svc.HoldSeats(context.Background(), uuid.NewString(), f.eventID, seats)
			var unavailable *booking.SeatsUnavailableError
			if errors.As(err, &unavailable) {
				return
			}
			if err != nil {
				t.Errorf("unexpected error: %v", err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			for _, s := range h.SeatIDs {
				if prev, taken := owner[s]; taken {
					t.Errorf("seat %d sold twice: holds %s and %s", s, prev, h.ID)
				}
				owner[s] = h.ID
			}
		})
	}
	wg.Wait()

	held := f.count(t, "SELECT count(*) FROM seats WHERE event_id = $1 AND status = 'held'", f.eventID)
	if held != len(owner) {
		t.Fatalf("database has %d held seats, successful holds account for %d", held, len(owner))
	}
}

func randomSeats(all []int64, n int) []int64 {
	shuffled := slices.Clone(all)
	rand.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
	return shuffled[:n]
}

func TestHoldSeats_RejectsInvalidSelections(t *testing.T) {
	f := setup(t, 10)
	_, otherEventSeats := seedEvent(t, f.pool, 1)

	tests := []struct {
		name  string
		seats []int64
		want  error
	}{
		{name: "no seats", seats: nil, want: booking.ErrInvalidSelection},
		{name: "more than the limit", seats: f.seatIDs[:7], want: booking.ErrInvalidSelection},
		{name: "same seat twice", seats: []int64{f.seatIDs[0], f.seatIDs[0]}, want: booking.ErrInvalidSelection},
		{name: "seat does not exist", seats: []int64{999_999}, want: booking.ErrSeatNotFound},
		{name: "seat of another event", seats: otherEventSeats, want: booking.ErrSeatNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := f.svc.HoldSeats(context.Background(), "cust-1", f.eventID, tt.seats)
			if !errors.Is(err, tt.want) {
				t.Fatalf("err = %v, want %v", err, tt.want)
			}
		})
	}

	if n := f.count(t, "SELECT count(*) FROM holds"); n != 0 {
		t.Fatalf("%d holds created by invalid requests, want 0", n)
	}
}

func TestHoldSeats_ReportsWhichSeatsAreTaken(t *testing.T) {
	f := setup(t, 5)
	f.hold(t, "early-bird", f.seatIDs[1])

	_, err := f.svc.HoldSeats(context.Background(), "late", f.eventID, f.seatIDs[:3])

	var unavailable *booking.SeatsUnavailableError
	if !errors.As(err, &unavailable) {
		t.Fatalf("err = %v, want *SeatsUnavailableError", err)
	}
	if !slices.Equal(unavailable.SeatIDs, []int64{f.seatIDs[1]}) {
		t.Fatalf("taken seats = %v, want [%d]", unavailable.SeatIDs, f.seatIDs[1])
	}
	// All or nothing: the free seats in the request were not reserved either.
	if n := f.count(t, "SELECT count(*) FROM seats WHERE status = 'held'"); n != 1 {
		t.Fatalf("%d seats held, want 1", n)
	}
}

// --- expiry -------------------------------------------------------------------

func TestExpireStaleHolds_PutsUnpaidSeatsBackOnSale(t *testing.T) {
	f := setup(t, 10)
	for i := range 5 { // more holds than one reaper batch
		f.hold(t, "walk-away", f.seatIDs[i])
	}

	f.clock.Advance(holdTTL - time.Second)
	if n, err := f.svc.ExpireStaleHolds(context.Background()); err != nil || n != 0 {
		t.Fatalf("before expiry: expired %d holds (err %v), want 0", n, err)
	}

	f.clock.Advance(time.Second)
	n, err := f.svc.ExpireStaleHolds(context.Background())
	if err != nil || n != 5 {
		t.Fatalf("at expiry: expired %d holds (err %v), want 5", n, err)
	}
	if held := f.count(t, "SELECT count(*) FROM seats WHERE status <> 'available'"); held != 0 {
		t.Fatalf("%d seats still unavailable after expiry", held)
	}

	f.hold(t, "next-customer", f.seatIDs[0]) // the seat can be sold again
}

// --- checkout -----------------------------------------------------------------

func TestCheckout_ConfirmsBookingAndQueuesConfirmation(t *testing.T) {
	f := setup(t, 5)
	h := f.hold(t, "cust-1", f.seatIDs[0], f.seatIDs[1])

	b, err := f.svc.Checkout(context.Background(), "cust-1", h.ID, "tok_visa")
	if err != nil {
		t.Fatal(err)
	}

	if b.TotalSatang != 2*seatPrice || !slices.Equal(b.SeatIDs, f.seatIDs[:2]) {
		t.Fatalf("booking = %+v", b)
	}
	if n := f.count(t, "SELECT count(*) FROM seats WHERE status = 'sold'"); n != 2 {
		t.Fatalf("%d seats sold, want 2", n)
	}
	if n := f.count(t, "SELECT count(*) FROM outbox_messages WHERE topic = $1", booking.TopicBookingConfirmed); n != 1 {
		t.Fatalf("%d confirmation messages queued, want 1", n)
	}

	got, err := f.svc.GetBooking(context.Background(), "cust-1", b.ID)
	if err != nil || got.ID != b.ID {
		t.Fatalf("GetBooking = %+v, %v", got, err)
	}
	if _, err := f.svc.GetBooking(context.Background(), "someone-else", b.ID); !errors.Is(err, booking.ErrBookingNotFound) {
		t.Fatalf("another customer's GetBooking err = %v, want ErrBookingNotFound", err)
	}
}

// The customer double-clicks "Pay", and the app retries on a flaky network.
func TestCheckout_ConcurrentDuplicateRequestsChargeOnce(t *testing.T) {
	f := setup(t, 5)
	h := f.hold(t, "cust-1", f.seatIDs[0])

	const requests = 20
	ids := make([]uuid.UUID, requests)
	var wg sync.WaitGroup
	for i := range requests {
		wg.Go(func() {
			b, err := f.svc.Checkout(context.Background(), "cust-1", h.ID, "tok_visa")
			if err != nil {
				t.Errorf("request %d: %v", i, err)
			}
			ids[i] = b.ID
		})
	}
	wg.Wait()

	for i, id := range ids {
		if id != ids[0] {
			t.Fatalf("request %d got booking %s, request 0 got %s", i, id, ids[0])
		}
	}
	if n := f.payments.chargeCount(); n != 1 {
		t.Fatalf("card charged %d times, want 1", n)
	}
	if n := f.count(t, "SELECT count(*) FROM bookings"); n != 1 {
		t.Fatalf("%d bookings, want 1", n)
	}
}

// The customer pays at the last second. While the card is being charged, the
// reaper on another instance expires the hold and the seats go back on sale.
func TestCheckout_HoldExpiresWhilePaying_ChargeIsRefunded(t *testing.T) {
	f := setup(t, 5)
	h := f.hold(t, "slow-payer", f.seatIDs[0])

	f.payments.duringPay = func() {
		f.clock.Advance(holdTTL)
		if _, err := f.svc.ExpireStaleHolds(context.Background()); err != nil {
			t.Error(err)
		}
	}

	_, err := f.svc.Checkout(context.Background(), "slow-payer", h.ID, "tok_visa")

	if !errors.Is(err, booking.ErrHoldNotActive) {
		t.Fatalf("err = %v, want ErrHoldNotActive", err)
	}
	if n := f.count(t, "SELECT count(*) FROM bookings"); n != 0 {
		t.Fatalf("%d bookings, want 0", n)
	}
	refunds := f.count(t, "SELECT count(*) FROM outbox_messages WHERE topic = $1", booking.TopicRefundRequested)
	if refunds != 1 {
		t.Fatalf("%d refunds queued, want 1: the customer paid for seats they did not get", refunds)
	}
}

func TestCheckout_DeclinedCardKeepsTheHoldForAnotherTry(t *testing.T) {
	f := setup(t, 5)
	h := f.hold(t, "cust-1", f.seatIDs[0])

	_, err := f.svc.Checkout(context.Background(), "cust-1", h.ID, "tok_declined")
	if !errors.Is(err, payment.ErrCardDeclined) {
		t.Fatalf("err = %v, want ErrCardDeclined", err)
	}

	if _, err := f.svc.Checkout(context.Background(), "cust-1", h.ID, "tok_other_card"); err != nil {
		t.Fatalf("second card: %v", err)
	}
}

func TestCheckout_RejectsHoldsThatCannotBePaid(t *testing.T) {
	f := setup(t, 5)
	ctx := context.Background()

	expired := f.hold(t, "cust-1", f.seatIDs[0])
	released := f.hold(t, "cust-1", f.seatIDs[1])
	if err := f.svc.ReleaseHold(ctx, "cust-1", released.ID); err != nil {
		t.Fatal(err)
	}
	someoneElses := f.hold(t, "cust-2", f.seatIDs[2])
	f.clock.Advance(holdTTL) // expired, though the reaper has not run yet

	tests := []struct {
		name   string
		holdID uuid.UUID
		want   error
	}{
		{name: "expired", holdID: expired.ID, want: booking.ErrHoldNotActive},
		{name: "released", holdID: released.ID, want: booking.ErrHoldNotActive},
		{name: "another customer's", holdID: someoneElses.ID, want: booking.ErrHoldNotFound},
		{name: "unknown", holdID: uuid.New(), want: booking.ErrHoldNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := f.svc.Checkout(ctx, "cust-1", tt.holdID, "tok_visa"); !errors.Is(err, tt.want) {
				t.Fatalf("err = %v, want %v", err, tt.want)
			}
		})
	}

	if n := f.payments.chargeCount(); n != 0 {
		t.Fatalf("%d charges made, want 0: nothing should be charged for a hold that cannot be paid", n)
	}
}

func TestRefundHandler_UsesAStableIdempotencyKey(t *testing.T) {
	payments := &fakePayments{}
	handler := booking.RefundHandler(payments)
	msg := outboxMessage(t, booking.RefundRequested{ChargeID: "ch_42", HoldID: uuid.New(), AmountSatang: 100})

	// The outbox may deliver the same message twice.
	for range 2 {
		if err := handler(context.Background(), msg); err != nil {
			t.Fatal(err)
		}
	}

	if len(payments.refunds) != 2 || payments.refunds[0].IdempotencyKey != payments.refunds[1].IdempotencyKey {
		t.Fatalf("refund requests = %+v, want the same key on every delivery", payments.refunds)
	}
}

func outboxMessage(t *testing.T, payload any) outbox.Message {
	t.Helper()
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return outbox.Message{ID: 1, Topic: booking.TopicRefundRequested, Payload: body}
}
