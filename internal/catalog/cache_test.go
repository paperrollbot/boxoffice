package catalog

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestAvailabilityCache_ConcurrentMissesShareOneLoad(t *testing.T) {
	var loads atomic.Int32
	release := make(chan struct{})
	cache := NewAvailabilityCache(func(context.Context, int64) (Availability, error) {
		loads.Add(1)
		<-release // a slow query, so all requests pile up behind it
		return Availability{Event: Event{ID: 1}}, nil
	}, time.Second)

	const requests = 200
	var started, done sync.WaitGroup
	started.Add(requests)
	for range requests {
		done.Go(func() {
			started.Done()
			if _, err := cache.Get(context.Background(), 1); err != nil {
				t.Error(err)
			}
		})
	}
	started.Wait()
	time.Sleep(20 * time.Millisecond) // let the goroutines reach the cache
	close(release)
	done.Wait()

	if n := loads.Load(); n != 1 {
		t.Fatalf("database was queried %d times for %d concurrent requests, want 1", n, requests)
	}
}

func TestAvailabilityCache_ReloadsAfterTTL(t *testing.T) {
	var loads atomic.Int32
	cache := NewAvailabilityCache(func(context.Context, int64) (Availability, error) {
		loads.Add(1)
		return Availability{}, nil
	}, time.Second)
	now := time.Now()
	cache.now = func() time.Time { return now }

	ctx := context.Background()
	_, _ = cache.Get(ctx, 1)
	_, _ = cache.Get(ctx, 1)
	if n := loads.Load(); n != 1 {
		t.Fatalf("loads = %d within TTL, want 1", n)
	}

	now = now.Add(time.Second)
	_, _ = cache.Get(ctx, 1)
	if n := loads.Load(); n != 2 {
		t.Fatalf("loads = %d after TTL, want 2", n)
	}
}

func TestAvailabilityCache_DoesNotCacheErrors(t *testing.T) {
	fail := true
	cache := NewAvailabilityCache(func(context.Context, int64) (Availability, error) {
		if fail {
			return Availability{}, errors.New("connection refused")
		}
		return Availability{Event: Event{ID: 1}}, nil
	}, time.Minute)

	if _, err := cache.Get(context.Background(), 1); err == nil {
		t.Fatal("want the load error")
	}
	fail = false
	if a, err := cache.Get(context.Background(), 1); err != nil || a.Event.ID != 1 {
		t.Fatalf("Get() = %+v, %v; a failed load must not be served from cache", a, err)
	}
}

func TestAvailabilityCache_CallerCancellationDoesNotFailOtherWaiters(t *testing.T) {
	release := make(chan struct{})
	cache := NewAvailabilityCache(func(ctx context.Context, _ int64) (Availability, error) {
		select {
		case <-release:
			return Availability{Event: Event{ID: 1}}, nil
		case <-ctx.Done():
			return Availability{}, ctx.Err()
		}
	}, time.Second)

	impatient, cancel := context.WithCancel(context.Background())
	firstErr := make(chan error)
	go func() {
		_, err := cache.Get(impatient, 1) // starts the shared load
		firstErr <- err
	}()
	time.Sleep(10 * time.Millisecond)

	patientResult := make(chan error)
	go func() {
		_, err := cache.Get(context.Background(), 1) // joins it
		patientResult <- err
	}()
	time.Sleep(10 * time.Millisecond)

	cancel() // the first visitor closes the tab
	if err := <-firstErr; !errors.Is(err, context.Canceled) {
		t.Fatalf("first caller err = %v, want context.Canceled", err)
	}

	close(release)
	if err := <-patientResult; err != nil {
		t.Fatalf("second caller err = %v; it must not inherit the first caller's cancellation", err)
	}
}
