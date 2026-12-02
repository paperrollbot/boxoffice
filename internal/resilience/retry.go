// Package resilience holds the small building blocks used to call services
// that are slow or unreliable: retries with backoff and a circuit breaker.
package resilience

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"
)

// Permanent marks an error that will not go away by trying again, such as a
// declined card or a validation error. Retry stops immediately on it, and the
// circuit breaker does not count it as a failure, because the dependency
// answered correctly.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

// IsPermanent reports whether err, or any error it wraps, was marked Permanent.
func IsPermanent(err error) bool {
	var p *permanentError
	return errors.As(err, &p)
}

type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

// Retry calls an operation again when it fails with a transient error.
//
// Only retry operations that are safe to repeat. Every call in this codebase
// that goes through Retry carries an idempotency key.
type Retry struct {
	MaxAttempts int           // total attempts, including the first one
	BaseDelay   time.Duration // upper bound of the wait before the second attempt
	MaxDelay    time.Duration // the wait never grows beyond this
}

// Do runs op until it succeeds, returns a permanent error, the attempts run
// out, or ctx is cancelled. It returns the last error from op.
func (r Retry) Do(ctx context.Context, op func(context.Context) error) error {
	for attempt := 1; ; attempt++ {
		err := op(ctx)
		if err == nil || IsPermanent(err) || attempt >= r.MaxAttempts {
			return err
		}

		timer := time.NewTimer(r.backoff(attempt))
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("%w (last error: %w)", ctx.Err(), err)
		case <-timer.C:
		}
	}
}

// backoff uses "full jitter": a random wait between zero and an exponentially
// growing ceiling. When a dependency recovers from an outage, clients that all
// failed together do not come back together in synchronised waves.
// See https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/
func (r Retry) backoff(attempt int) time.Duration {
	// BaseDelay * 2^(attempt-1). On large attempt counts the shift overflows
	// to zero or a negative number, which the cap below also catches.
	ceiling := r.BaseDelay << (attempt - 1)
	if ceiling <= 0 || ceiling > r.MaxDelay {
		ceiling = r.MaxDelay
	}
	if ceiling <= 0 {
		return 0
	}
	return rand.N(ceiling)
}
