package outbox_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paperrollbot/boxoffice/internal/outbox"
	"github.com/paperrollbot/boxoffice/internal/pgtest"
)

func TestMain(m *testing.M) { pgtest.Main(m) }

var discardLog = slog.New(slog.NewTextHandler(io.Discard, nil))

func enqueue(t *testing.T, pool *pgxpool.Pool, topic string, payload any) {
	t.Helper()
	err := pgx.BeginFunc(context.Background(), pool, func(tx pgx.Tx) error {
		return outbox.Enqueue(context.Background(), tx, topic, payload)
	})
	if err != nil {
		t.Fatal(err)
	}
}

func newRelay(pool *pgxpool.Pool, handlers map[string]outbox.Handler, now func() time.Time) *outbox.Relay {
	return outbox.NewRelay(pool, handlers, outbox.RelayOptions{
		BatchSize:      10,
		MaxAttempts:    3,
		HandlerTimeout: time.Second,
		Now:            now,
	}, discardLog)
}

func messageStatus(t *testing.T, pool *pgxpool.Pool) (status string, attempts int) {
	t.Helper()
	err := pool.QueryRow(context.Background(),
		"SELECT status, attempts FROM outbox_messages ORDER BY id LIMIT 1").Scan(&status, &attempts)
	if err != nil {
		t.Fatal(err)
	}
	return status, attempts
}

func TestRelay_DeliversCommittedMessages(t *testing.T) {
	pool := pgtest.NewDB(t)
	enqueue(t, pool, "booking.confirmed", map[string]string{"booking_id": "b-1"})

	var got []outbox.Message
	relay := newRelay(pool, map[string]outbox.Handler{
		"booking.confirmed": func(_ context.Context, msg outbox.Message) error {
			got = append(got, msg)
			return nil
		},
	}, nil)

	n, err := relay.ProcessBatch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 || len(got) != 1 {
		t.Fatalf("handled %d, delivered %d; want 1 and 1", n, len(got))
	}
	if string(got[0].Payload) != `{"booking_id": "b-1"}` {
		t.Fatalf("payload = %s", got[0].Payload)
	}
	if status, _ := messageStatus(t, pool); status != "published" {
		t.Fatalf("status = %q, want published", status)
	}

	// A published message is never delivered again.
	if n, _ := relay.ProcessBatch(context.Background()); n != 0 {
		t.Fatalf("second batch handled %d messages, want 0", n)
	}
}

func TestEnqueue_RolledBackTransactionLeavesNoMessage(t *testing.T) {
	pool := pgtest.NewDB(t)
	errBusiness := errors.New("booking failed")

	err := pgx.BeginFunc(context.Background(), pool, func(tx pgx.Tx) error {
		if err := outbox.Enqueue(context.Background(), tx, "booking.confirmed", map[string]string{}); err != nil {
			return err
		}
		return errBusiness // the business change fails after the message was written
	})
	if !errors.Is(err, errBusiness) {
		t.Fatalf("err = %v", err)
	}

	var count int
	if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM outbox_messages").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("found %d messages, want 0: a message must not outlive its rolled-back transaction", count)
	}
}

func TestRelay_RetriesWithBackoffThenMarksDead(t *testing.T) {
	pool := pgtest.NewDB(t)
	enqueue(t, pool, "payment.refund_requested", map[string]string{"charge_id": "ch_1"})

	now := time.Now()
	clock := func() time.Time { return now }
	calls := 0
	relay := newRelay(pool, map[string]outbox.Handler{
		"payment.refund_requested": func(context.Context, outbox.Message) error {
			calls++
			return errors.New("provider unavailable")
		},
	}, clock)

	ctx := context.Background()
	if _, err := relay.ProcessBatch(ctx); err != nil {
		t.Fatal(err)
	}
	if status, attempts := messageStatus(t, pool); status != "pending" || attempts != 1 {
		t.Fatalf("after 1st failure: status=%s attempts=%d, want pending/1", status, attempts)
	}

	// Not due yet: the backoff keeps the relay from hammering a failing handler.
	if n, _ := relay.ProcessBatch(ctx); n != 0 {
		t.Fatalf("message retried before its backoff elapsed")
	}

	for range 2 {
		now = now.Add(10 * time.Minute)
		if _, err := relay.ProcessBatch(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if status, attempts := messageStatus(t, pool); status != "dead" || attempts != 3 {
		t.Fatalf("after 3 failures: status=%s attempts=%d, want dead/3", status, attempts)
	}

	now = now.Add(time.Hour)
	if n, _ := relay.ProcessBatch(ctx); n != 0 || calls != 3 {
		t.Fatalf("dead message was delivered again (calls=%d)", calls)
	}
}

func TestRelay_ConcurrentRelaysDeliverEachMessageOnce(t *testing.T) {
	pool := pgtest.NewDB(t)
	const total = 60
	for i := range total {
		enqueue(t, pool, "booking.confirmed", map[string]int{"n": i})
	}

	var mu sync.Mutex
	deliveries := map[int64]int{}
	handler := func(_ context.Context, msg outbox.Message) error {
		time.Sleep(5 * time.Millisecond) // hold the claim long enough for relays to overlap
		mu.Lock()
		deliveries[msg.ID]++
		mu.Unlock()
		return nil
	}

	var wg sync.WaitGroup
	for range 4 { // four instances of the service
		relay := newRelay(pool, map[string]outbox.Handler{"booking.confirmed": handler}, nil)
		wg.Go(func() {
			for {
				n, err := relay.ProcessBatch(context.Background())
				if err != nil {
					t.Error(err)
					return
				}
				if n == 0 {
					return
				}
			}
		})
	}
	wg.Wait()

	if len(deliveries) != total {
		t.Fatalf("%d distinct messages delivered, want %d", len(deliveries), total)
	}
	for id, n := range deliveries {
		if n != 1 {
			t.Fatalf("message %d delivered %d times, want 1", id, n)
		}
	}
}
