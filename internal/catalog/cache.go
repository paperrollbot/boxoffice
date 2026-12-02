package catalog

import (
	"context"
	"strconv"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
)

// AvailabilityCache protects the database from the read storm when a big
// event goes on sale.
//
// At on-sale time tens of thousands of people refresh the same event page.
// Without a cache, every refresh runs the same aggregate query. With a plain
// TTL cache, every expiry still lets all the requests that arrive before the
// first reload finishes run the query together: a cache stampede. Two
// techniques work together here:
//
//   - A short TTL. Counts up to a second or two old are fine for a page that
//     says "120 seats left". The real check happens when seats are held, and
//     that always goes to the database.
//   - singleflight. On a miss, only one request per event runs the query.
//     Everyone else who arrives meanwhile waits for that result.
type AvailabilityCache struct {
	load        func(ctx context.Context, eventID int64) (Availability, error)
	ttl         time.Duration
	loadTimeout time.Duration
	now         func() time.Time

	flights singleflight.Group

	mu      sync.Mutex
	entries map[int64]cacheEntry
}

type cacheEntry struct {
	value     Availability
	expiresAt time.Time
}

// NewAvailabilityCache caches the results of load for ttl.
func NewAvailabilityCache(load func(context.Context, int64) (Availability, error), ttl time.Duration) *AvailabilityCache {
	return &AvailabilityCache{
		load:        load,
		ttl:         ttl,
		loadTimeout: 5 * time.Second,
		now:         time.Now,
		entries:     make(map[int64]cacheEntry),
	}
}

// Get returns the availability of an event, from cache when it is fresh.
// Errors are not cached, so a failed load is retried by the next request.
func (c *AvailabilityCache) Get(ctx context.Context, eventID int64) (Availability, error) {
	if a, ok := c.cached(eventID); ok {
		return a, nil
	}

	result := c.flights.DoChan(strconv.FormatInt(eventID, 10), func() (any, error) {
		// The load is shared by every waiting request, so it must not be
		// cancelled just because the request that started it gave up.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.loadTimeout)
		defer cancel()

		a, err := c.load(ctx, eventID)
		if err == nil {
			c.store(eventID, a)
		}
		return a, err
	})

	select {
	case r := <-result:
		if r.Err != nil {
			return Availability{}, r.Err
		}
		return r.Val.(Availability), nil
	case <-ctx.Done():
		return Availability{}, ctx.Err()
	}
}

func (c *AvailabilityCache) cached(eventID int64) (Availability, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[eventID]
	if !ok || !c.now().Before(e.expiresAt) {
		return Availability{}, false
	}
	return e.value, true
}

// The map only ever holds events that exist (failed loads are not stored), so
// its size is bounded by the number of events on sale.
func (c *AvailabilityCache) store(eventID int64, a Availability) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[eventID] = cacheEntry{value: a, expiresAt: c.now().Add(c.ttl)}
}
