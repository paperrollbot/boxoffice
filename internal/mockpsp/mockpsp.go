// Package mockpsp is a stand-in payment provider for local development, load
// tests and integration tests. It behaves like a real provider where it
// matters to us: it honours idempotency keys, declines some cards, and can be
// told to be slow or to fail.
package mockpsp

import (
	crand "crypto/rand"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"
)

// DeclinedCardToken is a card token that is always declined.
const DeclinedCardToken = "tok_declined"

// Config sets how badly the provider behaves.
type Config struct {
	// FailureRate is the fraction of requests, from 0 to 1, answered with
	// 503 Service Unavailable.
	FailureRate float64
	// Latency is added to every request, plus up to the same amount of jitter.
	Latency time.Duration
}

// Server is an in-memory payment provider.
type Server struct {
	cfg Config

	mu      sync.Mutex
	charges map[string]charge // by idempotency key
	refunds map[string]string // idempotency key -> charge ID
}

type charge struct {
	ID           string `json:"id"`
	AmountSatang int64  `json:"amount_satang"`
}

// New returns a Server.
func New(cfg Config) *Server {
	return &Server{
		cfg:     cfg,
		charges: make(map[string]charge),
		refunds: make(map[string]string),
	}
}

// Handler returns the provider's HTTP API.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/charges", s.withChaos(s.createCharge))
	mux.HandleFunc("POST /v1/refunds", s.withChaos(s.createRefund))
	return mux
}

// Charges returns how many distinct charges were created. Tests use it to
// prove that a customer was charged exactly once.
func (s *Server) Charges() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.charges)
}

// Refunds returns how many distinct refunds were created.
func (s *Server) Refunds() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.refunds)
}

func (s *Server) createCharge(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "idempotency_key_required"})
		return
	}
	var req struct {
		AmountSatang int64  `json:"amount_satang"`
		CardToken    string `json:"card_token"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.AmountSatang <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_request"})
		return
	}
	if req.CardToken == DeclinedCardToken {
		writeJSON(w, http.StatusPaymentRequired, map[string]string{"error": "card_declined"})
		return
	}

	s.mu.Lock()
	c, seen := s.charges[key]
	if !seen {
		c = charge{ID: "ch_" + randomID(), AmountSatang: req.AmountSatang}
		s.charges[key] = c
	}
	s.mu.Unlock()

	if seen {
		writeJSON(w, http.StatusOK, c) // a retry: same charge, no new money taken
		return
	}
	writeJSON(w, http.StatusCreated, c)
}

func (s *Server) createRefund(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	var req struct {
		ChargeID string `json:"charge_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || key == "" || req.ChargeID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_request"})
		return
	}

	s.mu.Lock()
	s.refunds[key] = req.ChargeID
	s.mu.Unlock()

	writeJSON(w, http.StatusOK, map[string]string{"charge_id": req.ChargeID, "status": "refunded"})
}

func (s *Server) withChaos(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.Latency > 0 {
			delay := s.cfg.Latency + rand.N(s.cfg.Latency+1)
			select {
			case <-time.After(delay):
			case <-r.Context().Done():
				return
			}
		}
		if rand.Float64() < s.cfg.FailureRate {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "temporarily_unavailable"})
			return
		}
		next(w, r)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func randomID() string {
	b := make([]byte, 12)
	_, _ = crand.Read(b)
	return fmt.Sprintf("%x", b)
}
