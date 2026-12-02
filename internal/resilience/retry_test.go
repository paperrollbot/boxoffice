package resilience

import (
	"context"
	"errors"
	"testing"
	"time"
)

var errTransient = errors.New("connection reset")

func fastRetry(attempts int) Retry {
	return Retry{MaxAttempts: attempts, BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond}
}

func TestRetry_SucceedsAfterTransientFailures(t *testing.T) {
	calls := 0
	err := fastRetry(5).Do(context.Background(), func(context.Context) error {
		calls++
		if calls < 3 {
			return errTransient
		}
		return nil
	})

	if err != nil {
		t.Fatalf("Do() = %v, want nil", err)
	}
	if calls != 3 {
		t.Fatalf("op called %d times, want 3", calls)
	}
}

func TestRetry_GivesUpAfterMaxAttempts(t *testing.T) {
	calls := 0
	err := fastRetry(4).Do(context.Background(), func(context.Context) error {
		calls++
		return errTransient
	})

	if !errors.Is(err, errTransient) {
		t.Fatalf("Do() = %v, want the last transient error", err)
	}
	if calls != 4 {
		t.Fatalf("op called %d times, want 4", calls)
	}
}

func TestRetry_StopsOnPermanentError(t *testing.T) {
	declined := errors.New("card declined")
	calls := 0
	err := fastRetry(5).Do(context.Background(), func(context.Context) error {
		calls++
		return Permanent(declined)
	})

	if !errors.Is(err, declined) {
		t.Fatalf("Do() = %v, want it to wrap %v", err, declined)
	}
	if calls != 1 {
		t.Fatalf("op called %d times, want 1: permanent errors must not be retried", calls)
	}
}

func TestRetry_StopsWhenContextIsCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	slow := Retry{MaxAttempts: 10, BaseDelay: time.Hour, MaxDelay: time.Hour}

	calls := 0
	err := slow.Do(ctx, func(context.Context) error {
		calls++
		cancel() // the client hangs up while we wait to retry
		return errTransient
	})

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Do() = %v, want context.Canceled", err)
	}
	if !errors.Is(err, errTransient) {
		t.Fatalf("Do() = %v, want it to keep the last error for debugging", err)
	}
	if calls != 1 {
		t.Fatalf("op called %d times, want 1", calls)
	}
}

func TestRetry_BackoffStaysWithinCeiling(t *testing.T) {
	r := Retry{MaxAttempts: 100, BaseDelay: 10 * time.Millisecond, MaxDelay: 200 * time.Millisecond}

	ceilings := map[int]time.Duration{
		1: 10 * time.Millisecond,
		2: 20 * time.Millisecond,
		3: 40 * time.Millisecond,
		5: 160 * time.Millisecond,
		6: 200 * time.Millisecond, // 320ms capped by MaxDelay
		// Large attempt counts overflow the shift; the cap must still hold.
		70: 200 * time.Millisecond,
	}
	for attempt, ceiling := range ceilings {
		for range 100 {
			if d := r.backoff(attempt); d < 0 || d >= ceiling {
				t.Fatalf("backoff(%d) = %v, want within [0, %v)", attempt, d, ceiling)
			}
		}
	}
}
