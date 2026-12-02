package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Idempotency makes POST requests safe to retry.
//
// A mobile app on a train sends "pay", the connection drops, and the app does
// not know whether the payment went through. With an Idempotency-Key header
// it can simply send the same request again. The first request with a key
// runs normally and its response is saved; any repeat gets the saved response
// back, and the handler does not run a second time.
//
// Keys are scoped to the customer, so one customer can never see another's
// saved response by guessing a key.
type Idempotency struct {
	pool *pgxpool.Pool
	log  *slog.Logger
	now  func() time.Time

	// lockTimeout is how long a request may stay "processing" before we
	// assume its instance crashed and let a retry take over the key.
	lockTimeout time.Duration
	// retention is how long saved responses are kept.
	retention time.Duration
}

// NewIdempotency returns the middleware's store.
func NewIdempotency(pool *pgxpool.Pool, log *slog.Logger) *Idempotency {
	return &Idempotency{
		pool:        pool,
		log:         log,
		now:         time.Now,
		lockTimeout: time.Minute,
		retention:   24 * time.Hour,
	}
}

const idempotencyHeader = "Idempotency-Key"

type savedRequest struct {
	requestHash    string
	status         string // "processing" or "completed"
	responseStatus int
	responseBody   []byte
}

// Middleware requires an Idempotency-Key header and replays saved responses.
func (s *Idempotency) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get(idempotencyHeader)
		if key == "" || len(key) > 255 {
			writeError(w, http.StatusBadRequest, "idempotency_key_required",
				"Send a unique Idempotency-Key header (at most 255 characters) and reuse it when retrying.")
			return
		}

		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
		if err != nil {
			writeError(w, http.StatusRequestEntityTooLarge, "body_too_large", "The request body is too large.")
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))

		ctx := r.Context()
		customer := customerFrom(ctx)
		fingerprint := requestFingerprint(r, body)

		saved, err := s.claim(ctx, customer, key, fingerprint)
		switch {
		case err != nil:
			s.log.ErrorContext(ctx, "claim idempotency key", "err", err)
			writeError(w, http.StatusInternalServerError, "internal_error", "Something went wrong on our side. Please try again.")
			return
		case saved == nil:
			// This request owns the key. Run it below.
		case saved.requestHash != fingerprint:
			writeError(w, http.StatusUnprocessableEntity, "idempotency_key_reused",
				"This Idempotency-Key was already used for a different request.")
			return
		case saved.status == "processing":
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusConflict, "request_in_progress",
				"A request with this Idempotency-Key is still being processed. Retry shortly.")
			return
		default:
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Idempotent-Replayed", "true")
			w.WriteHeader(saved.responseStatus)
			_, _ = w.Write(saved.responseBody)
			return
		}

		rec := &responseRecorder{header: make(http.Header), status: http.StatusOK}
		next.ServeHTTP(rec, r)

		// Save the outcome even if the client has hung up: it is about to
		// retry and should get this answer.
		saveCtx := context.WithoutCancel(ctx)
		if rec.status >= 500 {
			// The failure may be temporary. Forget the key so a retry runs
			// the request again instead of replaying the error forever.
			err = s.forget(saveCtx, customer, key)
		} else {
			err = s.complete(saveCtx, customer, key, rec.status, rec.body.Bytes())
		}
		if err != nil {
			s.log.ErrorContext(ctx, "save idempotent response", "err", err)
		}
		rec.copyTo(w)
	})
}

// claim tries to take ownership of a key for this request. It returns nil
// when this request now owns the key and must run, or the saved record when
// another request got there first.
func (s *Idempotency) claim(ctx context.Context, customer, key, fingerprint string) (*savedRequest, error) {
	now := s.now()

	// The primary key makes this atomic: of many concurrent requests with the
	// same key, exactly one insert succeeds.
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO idempotency_keys (customer_id, key, request_hash, status, locked_at, created_at)
		VALUES ($1, $2, $3, 'processing', $4, $4)
		ON CONFLICT (customer_id, key) DO NOTHING`,
		customer, key, fingerprint, now)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() == 1 {
		return nil, nil
	}

	// If the owner has been "processing" for too long, its instance probably
	// died mid-request. Take the key over so the customer is not stuck.
	tag, err = s.pool.Exec(ctx, `
		UPDATE idempotency_keys SET locked_at = $4
		WHERE customer_id = $1 AND key = $2 AND request_hash = $3
		  AND status = 'processing' AND locked_at < $5`,
		customer, key, fingerprint, now, now.Add(-s.lockTimeout))
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() == 1 {
		return nil, nil
	}

	var saved savedRequest
	var responseStatus *int
	err = s.pool.QueryRow(ctx, `
		SELECT request_hash, status, response_status, response_body
		FROM idempotency_keys WHERE customer_id = $1 AND key = $2`,
		customer, key,
	).Scan(&saved.requestHash, &saved.status, &responseStatus, &saved.responseBody)
	if errors.Is(err, pgx.ErrNoRows) {
		// The owner failed and forgot the key a moment ago. Ask the client to
		// retry rather than racing for it here.
		return &savedRequest{requestHash: fingerprint, status: "processing"}, nil
	}
	if responseStatus != nil {
		saved.responseStatus = *responseStatus
	}
	return &saved, err
}

func (s *Idempotency) complete(ctx context.Context, customer, key string, status int, body []byte) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE idempotency_keys
		SET status = 'completed', response_status = $3, response_body = $4
		WHERE customer_id = $1 AND key = $2`,
		customer, key, status, body)
	return err
}

func (s *Idempotency) forget(ctx context.Context, customer, key string) error {
	_, err := s.pool.Exec(ctx,
		"DELETE FROM idempotency_keys WHERE customer_id = $1 AND key = $2 AND status = 'processing'",
		customer, key)
	return err
}

// DeleteExpired removes saved responses older than the retention period and
// returns how many it removed. It runs periodically in the background.
func (s *Idempotency) DeleteExpired(ctx context.Context) (int64, error) {
	tag, err := s.pool.Exec(ctx,
		"DELETE FROM idempotency_keys WHERE created_at < $1", s.now().Add(-s.retention))
	return tag.RowsAffected(), err
}

// requestFingerprint identifies what was asked. Reusing a key for a different
// request is a client bug, and we refuse it instead of replaying an unrelated
// response.
func requestFingerprint(r *http.Request, body []byte) string {
	h := sha256.New()
	h.Write([]byte(r.Method + " " + r.URL.Path + "\n"))
	h.Write(body)
	return hex.EncodeToString(h.Sum(nil))
}

// responseRecorder buffers a handler's response so it can be saved before it
// is sent.
type responseRecorder struct {
	header      http.Header
	status      int
	body        bytes.Buffer
	wroteHeader bool
}

func (r *responseRecorder) Header() http.Header { return r.header }

func (r *responseRecorder) WriteHeader(status int) {
	if !r.wroteHeader {
		r.status = status
		r.wroteHeader = true
	}
}

func (r *responseRecorder) Write(b []byte) (int, error) {
	r.wroteHeader = true
	return r.body.Write(b)
}

func (r *responseRecorder) copyTo(w http.ResponseWriter) {
	for k, v := range r.header {
		w.Header()[k] = v
	}
	w.WriteHeader(r.status)
	_, _ = w.Write(r.body.Bytes())
}
