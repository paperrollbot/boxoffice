package resilience

import (
	"context"
	"errors"
	"sync"
	"time"
)

// ErrCircuitOpen is returned without calling the dependency while the breaker
// is open.
var ErrCircuitOpen = errors.New("circuit breaker is open")

// State is the position of a circuit breaker.
type State string

const (
	// StateClosed lets every call through and watches the failure rate.
	StateClosed State = "closed"
	// StateOpen rejects every call immediately until the cooldown has passed.
	StateOpen State = "open"
	// StateHalfOpen lets a single trial call through to test whether the
	// dependency has recovered.
	StateHalfOpen State = "half-open"
)

// Breaker stops calling a dependency that keeps failing.
//
// Without it, every request during a payment provider outage waits for its
// own timeout and retries, holding a goroutine and a connection. Requests pile
// up and the outage spreads to us. With the breaker open, callers get an
// immediate error they can show to the user, and the provider gets room to
// recover.
//
// The breaker opens on the failure *rate* over the last Window calls, not on
// a run of consecutive failures. Under real traffic a provider failing one
// call in five produces runs of five failures in a row within seconds, though
// retries would have absorbed every one of them. The load test in cmd/rush
// caught exactly that with an earlier, consecutive-failure version.
type Breaker struct {
	opts BreakerOptions

	mu       sync.Mutex
	state    State
	recent   outcomes
	openedAt time.Time
}

// BreakerOptions configures a Breaker.
type BreakerOptions struct {
	// Window is how many recent calls the failure rate is computed over. The
	// breaker never opens before it has seen this many calls.
	Window int
	// FailureRatio, between 0 and 1, opens the circuit when that share of the
	// recent calls failed.
	FailureRatio float64
	// Cooldown is how long the circuit stays open before a trial call.
	Cooldown time.Duration
	// OnStateChange, if set, is called on every transition, for logs and
	// metrics. It runs while the breaker's lock is held, so it must be quick
	// and must not call back into the breaker.
	OnStateChange func(from, to State)
	// Now is the clock. Defaults to time.Now; tests replace it.
	Now func() time.Time
}

// NewBreaker returns a closed breaker.
func NewBreaker(opts BreakerOptions) *Breaker {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &Breaker{
		opts:   opts,
		state:  StateClosed,
		recent: outcomes{failed: make([]bool, opts.Window)},
	}
}

// Do calls op if the breaker allows it and records the outcome.
func (b *Breaker) Do(op func() error) error {
	if err := b.allow(); err != nil {
		return err
	}
	err := op()
	b.record(err)
	return err
}

// State returns the current state.
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

func (b *Breaker) allow() error {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case StateOpen:
		if b.opts.Now().Sub(b.openedAt) < b.opts.Cooldown {
			return ErrCircuitOpen
		}
		// Cooldown is over: this call becomes the single trial call.
		b.setState(StateHalfOpen)
		return nil
	case StateHalfOpen:
		// A trial call is already in flight. Let it decide.
		return ErrCircuitOpen
	default:
		return nil
	}
}

func (b *Breaker) record(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	failed := countsAsFailure(err)

	switch b.state {
	case StateHalfOpen:
		if failed {
			b.open()
		} else {
			b.recent.reset() // start judging the recovered dependency afresh
			b.setState(StateClosed)
		}
	case StateClosed:
		b.recent.add(failed)
		if b.recent.full() && b.recent.failureRatio() >= b.opts.FailureRatio {
			b.open()
		}
	case StateOpen:
		// A call that started before the circuit opened. It has nothing new
		// to say.
	}
}

func (b *Breaker) open() {
	b.openedAt = b.opts.Now()
	b.setState(StateOpen)
}

func (b *Breaker) setState(to State) {
	from := b.state
	b.state = to
	if from != to && b.opts.OnStateChange != nil {
		b.opts.OnStateChange(from, to)
	}
}

// countsAsFailure decides which errors say something about the dependency's
// health. A permanent error (e.g. card declined) means it answered fine, and a
// cancelled context means our caller gave up, which is not the dependency's
// fault.
func countsAsFailure(err error) bool {
	return err != nil && !IsPermanent(err) && !errors.Is(err, context.Canceled)
}

// outcomes is a ring buffer of the most recent call results.
type outcomes struct {
	failed   []bool
	next     int // slot the next outcome is written to
	count    int // slots in use, up to len(failed)
	failures int // true values among the slots in use
}

func (o *outcomes) add(failed bool) {
	if o.count == len(o.failed) {
		if o.failed[o.next] { // the oldest outcome falls out of the window
			o.failures--
		}
	} else {
		o.count++
	}
	o.failed[o.next] = failed
	if failed {
		o.failures++
	}
	o.next = (o.next + 1) % len(o.failed)
}

func (o *outcomes) full() bool { return o.count == len(o.failed) }

func (o *outcomes) failureRatio() float64 {
	if o.count == 0 {
		return 0
	}
	return float64(o.failures) / float64(o.count)
}

func (o *outcomes) reset() {
	clear(o.failed)
	o.next, o.count, o.failures = 0, 0, 0
}
