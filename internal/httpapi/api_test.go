package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paperrollbot/boxoffice/internal/booking"
	"github.com/paperrollbot/boxoffice/internal/catalog"
	"github.com/paperrollbot/boxoffice/internal/mockpsp"
	"github.com/paperrollbot/boxoffice/internal/payment"
	"github.com/paperrollbot/boxoffice/internal/pgtest"
	"github.com/paperrollbot/boxoffice/internal/resilience"
)

func TestMain(m *testing.M) { pgtest.Main(m) }

// --- test harness ---------------------------------------------------------------

type testAPI struct {
	t           *testing.T
	url         string
	pool        *pgxpool.Pool
	psp         *mockpsp.Server
	pspDown     *atomic.Bool
	idempotency *Idempotency
	eventID     int64
	seatIDs     []int64
}

type apiOptions struct {
	ratePerSecond float64
	burst         int
}

func newTestAPI(t *testing.T, opts apiOptions) *testAPI {
	t.Helper()
	if opts.ratePerSecond == 0 {
		opts.ratePerSecond, opts.burst = 1000, 1000 // effectively off
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	pool := pgtest.NewDB(t)

	// The real mock provider, with a switch to simulate an outage.
	psp := mockpsp.New(mockpsp.Config{})
	pspDown := &atomic.Bool{}
	pspServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if pspDown.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		psp.Handler().ServeHTTP(w, r)
	}))
	t.Cleanup(pspServer.Close)

	payments := payment.NewClient(payment.Options{
		BaseURL:        pspServer.URL,
		AttemptTimeout: time.Second,
		Retry:          resilience.Retry{MaxAttempts: 2, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
		Breaker:        resilience.NewBreaker(resilience.BreakerOptions{Window: 100, FailureRatio: 1, Cooldown: time.Second}),
	})
	bookings := booking.NewService(pool, payments, booking.Options{
		HoldTTL: 10 * time.Minute, MaxSeatsPerHold: 6, ReapBatchSize: 100,
	}, log)
	catalogStore := catalog.NewStore(pool)
	idempotency := NewIdempotency(pool, log)

	handler := NewHandler(Deps{
		Bookings:     bookings,
		Catalog:      catalogStore,
		Availability: catalog.NewAvailabilityCache(catalogStore.Availability, 0),
		Idempotency:  idempotency,
		RateLimiter:  NewRateLimiter(opts.ratePerSecond, opts.burst),
		Ready:        func(ctx context.Context) error { return pool.Ping(ctx) },
		Log:          log,
	})
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	a := &testAPI{t: t, url: srv.URL, pool: pool, psp: psp, pspDown: pspDown, idempotency: idempotency}
	a.seedEvent()
	return a
}

func (a *testAPI) seedEvent() {
	ctx := context.Background()
	err := a.pool.QueryRow(ctx, `
		INSERT INTO events (name, venue, starts_at)
		VALUES ('Midnight Echoes', 'Riverside Arena', now() + interval '30 days')
		RETURNING id`).Scan(&a.eventID)
	if err != nil {
		a.t.Fatal(err)
	}
	rows, err := a.pool.Query(ctx, `
		INSERT INTO seats (event_id, section, row_label, seat_number, price_satang)
		SELECT $1, 'A', 'A', n, 450000 FROM generate_series(1, 10) AS n
		RETURNING id`, a.eventID)
	if err != nil {
		a.t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			a.t.Fatal(err)
		}
		a.seatIDs = append(a.seatIDs, id)
	}
}

type request struct {
	method, path   string
	customer       string
	idempotencyKey string
	body           any
}

type response struct {
	status int
	header http.Header
	body   []byte
}

func (r response) decode(t *testing.T, v any) {
	t.Helper()
	if err := json.Unmarshal(r.body, v); err != nil {
		t.Fatalf("decode %s: %v", r.body, err)
	}
}

func (r response) errorCode(t *testing.T) string {
	t.Helper()
	var e errorBody
	r.decode(t, &e)
	return e.Error.Code
}

func (a *testAPI) do(req request) response {
	a.t.Helper()
	var body io.Reader
	if req.body != nil {
		b, err := json.Marshal(req.body)
		if err != nil {
			a.t.Fatal(err)
		}
		body = bytes.NewReader(b)
	}
	httpReq, err := http.NewRequest(req.method, a.url+req.path, body)
	if err != nil {
		a.t.Fatal(err)
	}
	if req.customer != "" {
		httpReq.Header.Set("X-Customer-ID", req.customer)
	}
	if req.idempotencyKey != "" {
		httpReq.Header.Set(idempotencyHeader, req.idempotencyKey)
	}
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		a.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		a.t.Fatal(err)
	}
	return response{status: resp.StatusCode, header: resp.Header, body: b}
}

func (a *testAPI) holdSeats(customer string, seats ...int64) response {
	a.t.Helper()
	return a.do(request{
		method: "POST", path: "/v1/holds", customer: customer, idempotencyKey: uuid.NewString(),
		body: map[string]any{"event_id": a.eventID, "seat_ids": seats},
	})
}

func (a *testAPI) checkout(customer, holdID, key string) response {
	a.t.Helper()
	return a.do(request{
		method: "POST", path: "/v1/holds/" + holdID + "/checkout", customer: customer, idempotencyKey: key,
		body: map[string]string{"card_token": "tok_visa"},
	})
}

func (a *testAPI) count(sql string, args ...any) int {
	a.t.Helper()
	var n int
	if err := a.pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		a.t.Fatal(err)
	}
	return n
}

func expectStatus(t *testing.T, r response, want int) {
	t.Helper()
	if r.status != want {
		t.Fatalf("status = %d, want %d; body: %s", r.status, want, r.body)
	}
}

// --- the happy path -----------------------------------------------------------

func TestAPI_HoldPayAndViewBooking(t *testing.T) {
	a := newTestAPI(t, apiOptions{})
	availabilityPath := "/v1/events/" + strconv.FormatInt(a.eventID, 10) + "/availability"

	var before catalog.Availability
	r := a.do(request{method: "GET", path: availabilityPath})
	expectStatus(t, r, http.StatusOK)
	r.decode(t, &before)

	r = a.holdSeats("cust-1", a.seatIDs[0], a.seatIDs[1])
	expectStatus(t, r, http.StatusCreated)
	var hold holdResponse
	r.decode(t, &hold)
	if hold.TotalSatang != 900000 {
		t.Fatalf("hold total = %d, want 900000", hold.TotalSatang)
	}

	r = a.checkout("cust-1", hold.ID.String(), uuid.NewString())
	expectStatus(t, r, http.StatusCreated)
	var b bookingResponse
	r.decode(t, &b)

	r = a.do(request{method: "GET", path: "/v1/bookings/" + b.ID.String(), customer: "cust-1"})
	expectStatus(t, r, http.StatusOK)

	r = a.do(request{method: "GET", path: "/v1/bookings/" + b.ID.String(), customer: "cust-2"})
	expectStatus(t, r, http.StatusNotFound)

	var after catalog.Availability
	a.do(request{method: "GET", path: availabilityPath}).decode(t, &after)
	if got, want := after.Sections[0].Available, before.Sections[0].Available-2; got != want {
		t.Fatalf("available seats = %d after booking 2, want %d", got, want)
	}
}

func TestAPI_ErrorResponses(t *testing.T) {
	a := newTestAPI(t, apiOptions{})
	a.holdSeats("early-bird", a.seatIDs[0])

	tests := []struct {
		name       string
		req        request
		wantStatus int
		wantCode   string
	}{
		{
			name:       "seat already held",
			req:        request{method: "POST", path: "/v1/holds", customer: "late", idempotencyKey: "k1", body: map[string]any{"event_id": a.eventID, "seat_ids": []int64{a.seatIDs[0], a.seatIDs[1]}}},
			wantStatus: http.StatusConflict, wantCode: "seats_unavailable",
		},
		{
			name:       "too many seats",
			req:        request{method: "POST", path: "/v1/holds", customer: "greedy", idempotencyKey: "k2", body: map[string]any{"event_id": a.eventID, "seat_ids": a.seatIDs[1:9]}},
			wantStatus: http.StatusUnprocessableEntity, wantCode: "invalid_selection",
		},
		{
			name:       "no customer",
			req:        request{method: "POST", path: "/v1/holds", idempotencyKey: "k3", body: map[string]any{}},
			wantStatus: http.StatusUnauthorized, wantCode: "unauthenticated",
		},
		{
			name:       "no idempotency key",
			req:        request{method: "POST", path: "/v1/holds", customer: "c", body: map[string]any{"event_id": a.eventID, "seat_ids": []int64{a.seatIDs[2]}}},
			wantStatus: http.StatusBadRequest, wantCode: "idempotency_key_required",
		},
		{
			name:       "unknown field",
			req:        request{method: "POST", path: "/v1/holds", customer: "c", idempotencyKey: "k4", body: map[string]any{"event": 1}},
			wantStatus: http.StatusBadRequest, wantCode: "invalid_json",
		},
		{
			name:       "unknown event",
			req:        request{method: "GET", path: "/v1/events/999999/availability"},
			wantStatus: http.StatusNotFound, wantCode: "event_not_found",
		},
		{
			name:       "malformed hold ID",
			req:        request{method: "POST", path: "/v1/holds/not-a-uuid/checkout", customer: "c", idempotencyKey: "k5", body: map[string]string{"card_token": "tok_visa"}},
			wantStatus: http.StatusNotFound, wantCode: "not_found",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := a.do(tt.req)
			expectStatus(t, r, tt.wantStatus)
			if code := r.errorCode(t); code != tt.wantCode {
				t.Fatalf("error code = %q, want %q", code, tt.wantCode)
			}
		})
	}
}

func TestAPI_SeatsUnavailableListsTheTakenSeats(t *testing.T) {
	a := newTestAPI(t, apiOptions{})
	a.holdSeats("early-bird", a.seatIDs[1])

	r := a.holdSeats("late", a.seatIDs[0], a.seatIDs[1])

	expectStatus(t, r, http.StatusConflict)
	var body struct {
		Error struct {
			Details struct {
				SeatIDs []int64 `json:"seat_ids"`
			} `json:"details"`
		} `json:"error"`
	}
	r.decode(t, &body)
	if got := body.Error.Details.SeatIDs; len(got) != 1 || got[0] != a.seatIDs[1] {
		t.Fatalf("taken seats = %v, want [%d]", got, a.seatIDs[1])
	}
}

// --- idempotency ------------------------------------------------------------------

func TestAPI_RetriedCheckoutReplaysTheFirstResponse(t *testing.T) {
	a := newTestAPI(t, apiOptions{})
	var hold holdResponse
	a.holdSeats("cust-1", a.seatIDs[0]).decode(t, &hold)
	key := uuid.NewString()

	first := a.checkout("cust-1", hold.ID.String(), key)
	retry := a.checkout("cust-1", hold.ID.String(), key)

	expectStatus(t, first, http.StatusCreated)
	expectStatus(t, retry, http.StatusCreated)
	if !bytes.Equal(first.body, retry.body) {
		t.Fatalf("retry body differs:\nfirst: %s\nretry: %s", first.body, retry.body)
	}
	if retry.header.Get("Idempotent-Replayed") != "true" {
		t.Fatal("retry was not marked as replayed")
	}
	if n := a.psp.Charges(); n != 1 {
		t.Fatalf("customer charged %d times, want 1", n)
	}
}

func TestAPI_ConcurrentRequestsWithTheSameKeyRunOnce(t *testing.T) {
	a := newTestAPI(t, apiOptions{})
	req := request{
		method: "POST", path: "/v1/holds", customer: "cust-1", idempotencyKey: "same-key",
		body: map[string]any{"event_id": a.eventID, "seat_ids": []int64{a.seatIDs[0]}},
	}

	statuses := make([]int, 20)
	var wg sync.WaitGroup
	for i := range statuses {
		wg.Go(func() { statuses[i] = a.do(req).status })
	}
	wg.Wait()

	for i, s := range statuses {
		// Each duplicate either waited for the first to finish and got its
		// response replayed, or was told the first is still running.
		if s != http.StatusCreated && s != http.StatusConflict {
			t.Fatalf("request %d: status %d, want 201 or 409", i, s)
		}
	}
	if n := a.count("SELECT count(*) FROM holds"); n != 1 {
		t.Fatalf("%d holds created, want 1", n)
	}
}

func TestAPI_KeyReusedForADifferentRequestIsRejected(t *testing.T) {
	a := newTestAPI(t, apiOptions{})
	hold := func(seat int64) response {
		return a.do(request{
			method: "POST", path: "/v1/holds", customer: "cust-1", idempotencyKey: "reused",
			body: map[string]any{"event_id": a.eventID, "seat_ids": []int64{seat}},
		})
	}

	expectStatus(t, hold(a.seatIDs[0]), http.StatusCreated)
	r := hold(a.seatIDs[1])

	expectStatus(t, r, http.StatusUnprocessableEntity)
	if code := r.errorCode(t); code != "idempotency_key_reused" {
		t.Fatalf("error code = %q", code)
	}
}

func TestAPI_KeysAreScopedToTheCustomer(t *testing.T) {
	a := newTestAPI(t, apiOptions{})
	body := map[string]any{"event_id": a.eventID, "seat_ids": []int64{a.seatIDs[0]}}

	expectStatus(t, a.do(request{method: "POST", path: "/v1/holds", customer: "alice", idempotencyKey: "k", body: body}), http.StatusCreated)
	r := a.do(request{method: "POST", path: "/v1/holds", customer: "mallory", idempotencyKey: "k", body: body})

	// Mallory's request runs on its own (and loses the seat); she does not
	// get Alice's saved response.
	expectStatus(t, r, http.StatusConflict)
	if r.header.Get("Idempotent-Replayed") != "" {
		t.Fatal("another customer's response was replayed")
	}
}

// The payment provider has an outage. The checkout fails with 503, the client
// retries with the same key once it is back, and the purchase completes.
func TestAPI_FailedRequestCanBeRetriedWithTheSameKey(t *testing.T) {
	a := newTestAPI(t, apiOptions{})
	var hold holdResponse
	a.holdSeats("cust-1", a.seatIDs[0]).decode(t, &hold)
	key := uuid.NewString()

	a.pspDown.Store(true)
	r := a.checkout("cust-1", hold.ID.String(), key)
	expectStatus(t, r, http.StatusServiceUnavailable)
	if r.header.Get("Retry-After") == "" {
		t.Fatal("503 without Retry-After")
	}

	a.pspDown.Store(false)
	r = a.checkout("cust-1", hold.ID.String(), key)
	expectStatus(t, r, http.StatusCreated)
	if r.header.Get("Idempotent-Replayed") != "" {
		t.Fatal("the 503 was replayed instead of running the request again")
	}
}

// An instance crashed halfway through a request and left its key marked as
// processing. Once the lock is stale, a retry takes it over.
func TestAPI_StaleInProgressKeyIsTakenOver(t *testing.T) {
	a := newTestAPI(t, apiOptions{})
	body := map[string]any{"event_id": a.eventID, "seat_ids": []int64{a.seatIDs[0]}}
	bodyJSON, _ := json.Marshal(body)
	fingerprint := requestFingerprint(httptest.NewRequest("POST", "/v1/holds", nil), bodyJSON)

	_, err := a.pool.Exec(context.Background(), `
		INSERT INTO idempotency_keys (customer_id, key, request_hash, status, locked_at, created_at)
		VALUES ('cust-1', 'crashed', $1, 'processing', $2, $2)`,
		fingerprint, time.Now().Add(-2*a.idempotency.lockTimeout))
	if err != nil {
		t.Fatal(err)
	}

	r := a.do(request{method: "POST", path: "/v1/holds", customer: "cust-1", idempotencyKey: "crashed", body: body})

	expectStatus(t, r, http.StatusCreated)
}

// --- rate limiting --------------------------------------------------------------

func TestAPI_RateLimitsEachCustomer(t *testing.T) {
	a := newTestAPI(t, apiOptions{ratePerSecond: 0.001, burst: 2})

	expectStatus(t, a.holdSeats("bot", a.seatIDs[0]), http.StatusCreated)
	expectStatus(t, a.holdSeats("bot", a.seatIDs[1]), http.StatusCreated)
	r := a.holdSeats("bot", a.seatIDs[2])

	expectStatus(t, r, http.StatusTooManyRequests)
	if r.header.Get("Retry-After") == "" {
		t.Fatal("429 without Retry-After")
	}
	expectStatus(t, a.holdSeats("human", a.seatIDs[3]), http.StatusCreated)
}

// --- operations -------------------------------------------------------------------

func TestAPI_Readiness(t *testing.T) {
	ready := errors.New("shutting down")
	h := NewHandler(Deps{
		Ready:       func(context.Context) error { return ready },
		RateLimiter: NewRateLimiter(1, 1),
		Log:         slog.New(slog.NewTextHandler(io.Discard, nil)),
	})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("draining instance: /readyz = %d, want 503", rec.Code)
	}

	ready = nil
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("healthy instance: /readyz = %d, want 200", rec.Code)
	}
	if rec.Header().Get("X-Request-ID") == "" {
		t.Fatal("response has no X-Request-ID")
	}
}
