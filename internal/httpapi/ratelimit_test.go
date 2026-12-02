package httpapi

import (
	"testing"
	"time"
)

func TestRateLimiter_AllowsABurstThenThrottles(t *testing.T) {
	l := NewRateLimiter(1, 3) // 1 request/second, bursts of 3
	now := time.Now()
	l.now = func() time.Time { return now }

	for i := range 3 {
		if ok, _ := l.allow("bot"); !ok {
			t.Fatalf("request %d of the burst was rejected", i+1)
		}
	}

	ok, retryAfter := l.allow("bot")
	if ok {
		t.Fatal("request beyond the burst was allowed")
	}
	if retryAfter <= 0 || retryAfter > time.Second {
		t.Fatalf("retryAfter = %v, want (0, 1s]", retryAfter)
	}

	now = now.Add(retryAfter)
	if ok, _ := l.allow("bot"); !ok {
		t.Fatal("request after Retry-After was rejected")
	}
}

func TestRateLimiter_RejectedRequestsDoNotUseUpTokens(t *testing.T) {
	l := NewRateLimiter(1, 1)
	now := time.Now()
	l.now = func() time.Time { return now }

	l.allow("bot")
	for range 50 { // hammering while throttled must not push the next slot further out
		l.allow("bot")
	}

	now = now.Add(time.Second)
	if ok, _ := l.allow("bot"); !ok {
		t.Fatal("rejected requests consumed tokens; the client is locked out")
	}
}

func TestRateLimiter_CustomersHaveSeparateBuckets(t *testing.T) {
	l := NewRateLimiter(1, 1)

	l.allow("bot")
	if ok, _ := l.allow("bot"); ok {
		t.Fatal("bot should be throttled")
	}
	if ok, _ := l.allow("human"); !ok {
		t.Fatal("another customer was throttled because of the bot")
	}
}

func TestRateLimiter_PruneForgetsIdleCustomers(t *testing.T) {
	l := NewRateLimiter(1, 1)
	now := time.Now()
	l.now = func() time.Time { return now }

	l.allow("left-an-hour-ago")
	now = now.Add(time.Hour)
	l.allow("active")

	if removed := l.Prune(); removed != 1 {
		t.Fatalf("Prune() removed %d, want 1", removed)
	}
	if _, kept := l.buckets["active"]; !kept {
		t.Fatal("Prune() removed an active customer")
	}
}
