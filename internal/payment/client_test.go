package payment

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/paperrollbot/boxoffice/internal/resilience"
)

// scriptedPSP answers each request with the next status code in its script
// and records what it received.
type scriptedPSP struct {
	script []int

	mu   sync.Mutex
	keys []string
}

func (p *scriptedPSP) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	n := len(p.keys)
	p.keys = append(p.keys, r.Header.Get("Idempotency-Key"))
	p.mu.Unlock()

	status := p.script[min(n, len(p.script)-1)]
	w.WriteHeader(status)
	if status == http.StatusCreated {
		_, _ = w.Write([]byte(`{"id":"ch_123","amount_satang":350000}`))
	}
}

func (p *scriptedPSP) calls() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.keys...)
}

func newTestClient(t *testing.T, handler http.Handler, breaker *resilience.Breaker) *Client {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	if breaker == nil {
		breaker = resilience.NewBreaker(resilience.BreakerOptions{Window: 100, FailureRatio: 1, Cooldown: time.Minute})
	}
	return NewClient(Options{
		BaseURL:        srv.URL,
		AttemptTimeout: 200 * time.Millisecond,
		Retry:          resilience.Retry{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond},
		Breaker:        breaker,
	})
}

var testCharge = ChargeRequest{IdempotencyKey: "hold:abc", AmountSatang: 350000, CardToken: "tok_visa"}

func TestCharge_RetriesTransientFailuresWithTheSameIdempotencyKey(t *testing.T) {
	psp := &scriptedPSP{script: []int{503, 502, 201}}
	client := newTestClient(t, psp, nil)

	charge, err := client.Charge(context.Background(), testCharge)

	if err != nil {
		t.Fatalf("Charge() error = %v", err)
	}
	if charge.ID != "ch_123" {
		t.Fatalf("charge ID = %q, want ch_123", charge.ID)
	}
	keys := psp.calls()
	if len(keys) != 3 {
		t.Fatalf("provider got %d calls, want 3", len(keys))
	}
	for i, k := range keys {
		if k != testCharge.IdempotencyKey {
			t.Fatalf("call %d sent Idempotency-Key %q, want %q on every attempt", i, k, testCharge.IdempotencyKey)
		}
	}
}

func TestCharge_DeclinedCardIsNotRetried(t *testing.T) {
	psp := &scriptedPSP{script: []int{402}}
	client := newTestClient(t, psp, nil)

	_, err := client.Charge(context.Background(), testCharge)

	if !errors.Is(err, ErrCardDeclined) {
		t.Fatalf("Charge() error = %v, want ErrCardDeclined", err)
	}
	if n := len(psp.calls()); n != 1 {
		t.Fatalf("provider got %d calls, want 1", n)
	}
}

func TestCharge_ReturnsUnavailableWhenRetriesRunOut(t *testing.T) {
	psp := &scriptedPSP{script: []int{503}}
	client := newTestClient(t, psp, nil)

	_, err := client.Charge(context.Background(), testCharge)

	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Charge() error = %v, want ErrUnavailable", err)
	}
	if n := len(psp.calls()); n != 3 {
		t.Fatalf("provider got %d calls, want 3", n)
	}
}

func TestCharge_TimesOutASlowProvider(t *testing.T) {
	release := make(chan struct{})
	slow := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release })
	client := newTestClient(t, slow, nil)
	t.Cleanup(func() { close(release) }) // cleanups run LIFO: unblock handlers before the server closes

	start := time.Now()
	_, err := client.Charge(context.Background(), testCharge)

	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Charge() error = %v, want ErrUnavailable", err)
	}
	// 3 attempts x 200ms timeout, plus a little backoff.
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Charge() took %v; the attempt timeout was not enforced", elapsed)
	}
}

func TestCharge_OpenCircuitFailsFastWithoutCallingTheProvider(t *testing.T) {
	psp := &scriptedPSP{script: []int{503}}
	breaker := resilience.NewBreaker(resilience.BreakerOptions{Window: 3, FailureRatio: 1, Cooldown: time.Minute})
	client := newTestClient(t, psp, breaker)

	// The first call fails 3 times, which opens the circuit.
	if _, err := client.Charge(context.Background(), testCharge); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("first Charge() error = %v, want ErrUnavailable", err)
	}
	callsBefore := len(psp.calls())

	_, err := client.Charge(context.Background(), testCharge)

	if !errors.Is(err, resilience.ErrCircuitOpen) || !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Charge() error = %v, want ErrUnavailable wrapping ErrCircuitOpen", err)
	}
	if n := len(psp.calls()); n != callsBefore {
		t.Fatalf("provider got %d more calls while the circuit was open, want 0", n-callsBefore)
	}
}
