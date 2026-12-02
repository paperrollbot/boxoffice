// Package payment is the client for the external payment service provider
// (PSP) that charges and refunds cards.
package payment

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/paperrollbot/boxoffice/internal/resilience"
)

var (
	// ErrCardDeclined means the provider refused the card. Retrying will not
	// help; the customer has to use another card.
	ErrCardDeclined = errors.New("card declined")

	// ErrUnavailable means the provider could not be reached or kept failing.
	// Nothing was charged that we know of, and the request is safe to repeat
	// later with the same idempotency key.
	ErrUnavailable = errors.New("payment provider unavailable")
)

// ChargeRequest asks the provider to take money from a card.
type ChargeRequest struct {
	// IdempotencyKey makes the charge safe to send more than once: the
	// provider returns the original charge instead of creating a new one.
	IdempotencyKey string
	AmountSatang   int64
	CardToken      string
}

// Charge is a successful charge.
type Charge struct {
	ID           string `json:"id"`
	AmountSatang int64  `json:"amount_satang"`
}

// RefundRequest asks the provider to return a charge in full.
type RefundRequest struct {
	IdempotencyKey string
	ChargeID       string
}

// Options configures a Client.
type Options struct {
	BaseURL string

	// AttemptTimeout bounds a single HTTP call. Retries get their own timeout.
	AttemptTimeout time.Duration
	Retry          resilience.Retry
	Breaker        *resilience.Breaker
}

// Client talks to the PSP over HTTP. Each call has a timeout, transient
// failures are retried with backoff, and a circuit breaker fails fast while
// the provider is down.
type Client struct {
	baseURL        string
	http           *http.Client
	attemptTimeout time.Duration
	retry          resilience.Retry
	breaker        *resilience.Breaker
}

// NewClient returns a Client.
func NewClient(opts Options) *Client {
	return &Client{
		baseURL:        opts.BaseURL,
		http:           &http.Client{},
		attemptTimeout: opts.AttemptTimeout,
		retry:          opts.Retry,
		breaker:        opts.Breaker,
	}
}

// Charge takes money from a card.
func (c *Client) Charge(ctx context.Context, req ChargeRequest) (Charge, error) {
	body := map[string]any{"amount_satang": req.AmountSatang, "card_token": req.CardToken}

	var charge Charge
	err := c.post(ctx, "/v1/charges", req.IdempotencyKey, body, &charge)
	return charge, err
}

// Refund returns a charge to the customer.
func (c *Client) Refund(ctx context.Context, req RefundRequest) error {
	body := map[string]any{"charge_id": req.ChargeID}
	return c.post(ctx, "/v1/refunds", req.IdempotencyKey, body, nil)
}

func (c *Client) post(ctx context.Context, path, idempotencyKey string, body, out any) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("encode request: %w", err)
	}

	// The breaker sits inside the retry loop. Once it opens, the next attempt
	// gets ErrCircuitOpen, which is permanent, and the retry loop stops at once
	// instead of waiting out its remaining attempts.
	err = c.retry.Do(ctx, func(ctx context.Context) error {
		err := c.breaker.Do(func() error {
			return c.attempt(ctx, path, idempotencyKey, payload, out)
		})
		if errors.Is(err, resilience.ErrCircuitOpen) {
			return resilience.Permanent(err)
		}
		return err
	})

	switch {
	case err == nil, errors.Is(err, ErrCardDeclined):
		return err
	default:
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
}

// attempt makes one HTTP call. It decides which failures are worth retrying.
func (c *Client) attempt(ctx context.Context, path, idempotencyKey string, payload []byte, out any) error {
	ctx, cancel := context.WithTimeout(ctx, c.attemptTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(payload))
	if err != nil {
		return resilience.Permanent(err)
	}
	req.Header.Set("Content-Type", "application/json")
	// The same key is sent on every retry. That is what makes retrying a
	// charge safe: the provider can tell a retry from a second purchase.
	req.Header.Set("Idempotency-Key", idempotencyKey)

	resp, err := c.http.Do(req)
	if err != nil {
		return err // network error or timeout: retry
	}
	defer resp.Body.Close()

	switch {
	case resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated:
		if out == nil {
			return nil
		}
		return json.NewDecoder(resp.Body).Decode(out)
	case resp.StatusCode == http.StatusPaymentRequired:
		return resilience.Permanent(ErrCardDeclined)
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		return fmt.Errorf("provider returned %d", resp.StatusCode) // retry
	default:
		// Any other 4xx means our request is wrong. Sending it again will not
		// fix it.
		return resilience.Permanent(fmt.Errorf("provider rejected request with status %d", resp.StatusCode))
	}
}
