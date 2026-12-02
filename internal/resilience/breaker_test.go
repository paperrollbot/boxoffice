package resilience

import (
	"context"
	"errors"
	"testing"
	"time"
)

type fakeClock struct{ t time.Time }

func (c *fakeClock) Now() time.Time          { return c.t }
func (c *fakeClock) Advance(d time.Duration) { c.t = c.t.Add(d) }

// Opens when half of the last 10 calls failed.
func newTestBreaker(clock *fakeClock) *Breaker {
	return NewBreaker(BreakerOptions{Window: 10, FailureRatio: 0.5, Cooldown: 10 * time.Second, Now: clock.Now})
}

func fail() error    { return errTransient }
func succeed() error { return nil }

func tripped(clock *fakeClock) *Breaker {
	b := newTestBreaker(clock)
	for range 10 {
		_ = b.Do(fail)
	}
	return b
}

func TestBreaker_OpensWhenTheFailureRateIsHigh(t *testing.T) {
	b := newTestBreaker(&fakeClock{t: time.Now()})

	for i := range 10 { // a real outage: half the calls fail
		if i%2 == 0 {
			_ = b.Do(fail)
		} else {
			_ = b.Do(succeed)
		}
	}
	if got := b.State(); got != StateOpen {
		t.Fatalf("state = %s, want open", got)
	}

	called := false
	err := b.Do(func() error { called = true; return nil })
	if !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("Do() = %v, want ErrCircuitOpen", err)
	}
	if called {
		t.Fatal("an open breaker must not call the dependency")
	}
}

// Regression test for what the load test found: a provider failing one call
// in five, which retries handle fine, must not trip the breaker, however the
// failures happen to cluster.
func TestBreaker_StaysClosedUnderAModestFailureRate(t *testing.T) {
	b := newTestBreaker(&fakeClock{t: time.Now()})

	// 1000 calls at a 20% failure rate, including runs of 2 failures in a row
	// (which a "N consecutive failures" breaker with a small N would trip on).
	pattern := []bool{true, true, false, false, false, false, false, false, false, false}
	for i := range 1000 {
		if pattern[i%len(pattern)] {
			_ = b.Do(fail)
		} else {
			_ = b.Do(succeed)
		}
	}

	if got := b.State(); got != StateClosed {
		t.Fatalf("state = %s, want closed at a 20%% failure rate", got)
	}
}

func TestBreaker_WaitsForAFullWindowBeforeJudging(t *testing.T) {
	b := newTestBreaker(&fakeClock{t: time.Now()})

	for range 9 {
		_ = b.Do(fail)
	}

	if got := b.State(); got != StateClosed {
		t.Fatalf("state = %s after 9 calls, want closed: too few calls to judge", got)
	}
}

func TestBreaker_IgnoresPermanentErrorsAndCancellations(t *testing.T) {
	b := newTestBreaker(&fakeClock{t: time.Now()})

	for range 20 {
		_ = b.Do(func() error { return Permanent(errors.New("card declined")) })
		_ = b.Do(func() error { return context.Canceled })
	}

	if got := b.State(); got != StateClosed {
		t.Fatalf("state = %s, want closed: declines and cancellations say nothing about the provider's health", got)
	}
}

func TestBreaker_HalfOpenTrialCallDecidesTheState(t *testing.T) {
	tests := []struct {
		name      string
		trial     func() error
		wantState State
	}{
		{name: "trial succeeds", trial: succeed, wantState: StateClosed},
		{name: "trial fails", trial: fail, wantState: StateOpen},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clock := &fakeClock{t: time.Now()}
			b := tripped(clock)

			clock.Advance(10 * time.Second)
			_ = b.Do(tt.trial)

			if got := b.State(); got != tt.wantState {
				t.Fatalf("state = %s, want %s", got, tt.wantState)
			}
		})
	}
}

func TestBreaker_RecoveredDependencyStartsWithACleanSlate(t *testing.T) {
	clock := &fakeClock{t: time.Now()}
	b := tripped(clock)
	clock.Advance(10 * time.Second)
	_ = b.Do(succeed) // trial succeeds, circuit closes

	_ = b.Do(fail) // one failure must not re-open it on the strength of the old window

	if got := b.State(); got != StateClosed {
		t.Fatalf("state = %s, want closed", got)
	}
}

func TestBreaker_AllowsOnlyOneTrialCallAtATime(t *testing.T) {
	clock := &fakeClock{t: time.Now()}
	b := tripped(clock)
	clock.Advance(10 * time.Second)

	trialStarted := make(chan struct{})
	finishTrial := make(chan struct{})
	done := make(chan error)
	go func() {
		done <- b.Do(func() error {
			close(trialStarted)
			<-finishTrial
			return nil
		})
	}()
	<-trialStarted

	if err := b.Do(succeed); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("second call during trial = %v, want ErrCircuitOpen", err)
	}

	close(finishTrial)
	if err := <-done; err != nil {
		t.Fatalf("trial call = %v, want nil", err)
	}
	if got := b.State(); got != StateClosed {
		t.Fatalf("state = %s, want closed", got)
	}
}

func TestBreaker_ReportsStateChanges(t *testing.T) {
	clock := &fakeClock{t: time.Now()}
	var transitions []string
	b := NewBreaker(BreakerOptions{
		Window:        1,
		FailureRatio:  1,
		Cooldown:      time.Second,
		Now:           clock.Now,
		OnStateChange: func(from, to State) { transitions = append(transitions, string(from)+"->"+string(to)) },
	})

	_ = b.Do(fail)
	clock.Advance(time.Second)
	_ = b.Do(succeed)

	want := []string{"closed->open", "open->half-open", "half-open->closed"}
	if len(transitions) != len(want) {
		t.Fatalf("transitions = %v, want %v", transitions, want)
	}
	for i := range want {
		if transitions[i] != want[i] {
			t.Fatalf("transitions = %v, want %v", transitions, want)
		}
	}
}
