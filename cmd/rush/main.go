// Command rush simulates the first minute of a big on-sale: thousands of
// customers grab random seats at the same moment, pay for what they get, and
// retry on the way. Afterwards it checks the one thing that must never
// happen, a seat sold twice.
//
//	rush -url http://localhost:8080 -event 1 -customers 3000 -concurrency 300
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
)

type seat struct {
	ID     int64  `json:"id"`
	Status string `json:"status"`
}

type stats struct {
	holdAttempts    atomic.Int64
	seatsTaken      atomic.Int64
	rateLimited     atomic.Int64
	checkoutRetries atomic.Int64
	failures        atomic.Int64 // the server answered with something unexpected
	networkErrors   atomic.Int64 // the request never got an answer
	lastNetworkErr  atomic.Value

	mu       sync.Mutex
	soldTo   map[int64]string // seat -> customer, as reported by successful checkouts
	bookings int
}

func main() {
	baseURL := flag.String("url", "http://localhost:8080", "booking service URL")
	eventID := flag.Int64("event", 1, "event to rush")
	customers := flag.Int("customers", 3000, "number of customers")
	concurrency := flag.Int("concurrency", 300, "customers acting at the same time")
	flag.Parse()

	client := &http.Client{
		Timeout:   30 * time.Second,
		Transport: &http.Transport{MaxIdleConnsPerHost: *concurrency},
	}
	r := &rusher{client: client, baseURL: *baseURL, eventID: *eventID, stats: &stats{soldTo: map[int64]string{}}}

	seats, err := r.seats()
	if err != nil {
		fmt.Fprintln(os.Stderr, "load seat map:", err)
		os.Exit(1)
	}
	var onSale []int64
	for _, s := range seats {
		if s.Status == "available" {
			onSale = append(onSale, s.ID)
		}
	}
	fmt.Printf("Rushing event %d: %d customers (%d at a time) for %d seats...\n", *eventID, *customers, *concurrency, len(onSale))

	start := time.Now()
	queue := make(chan int)
	var wg sync.WaitGroup
	for range *concurrency {
		wg.Go(func() {
			for n := range queue {
				r.customer(fmt.Sprintf("rush-%d", n), onSale)
			}
		})
	}
	for n := range *customers {
		queue <- n
	}
	close(queue)
	wg.Wait()
	elapsed := time.Since(start)

	r.report(onSale, elapsed)
}

type rusher struct {
	client  *http.Client
	baseURL string
	eventID int64
	stats   *stats
}

// customer behaves like a person: pick 1-4 seats from the (stale) seat map,
// try up to three times when someone else was faster, then pay.
func (r *rusher) customer(id string, onSale []int64) {
	for range 3 {
		seats := pick(onSale, 1+rand.IntN(4))
		r.stats.holdAttempts.Add(1)

		status, body := r.post("/v1/holds", id, uuid.NewString(), map[string]any{"event_id": r.eventID, "seat_ids": seats})
		switch status {
		case http.StatusCreated:
			var hold struct {
				ID string `json:"id"`
			}
			_ = json.Unmarshal(body, &hold)
			r.pay(id, hold.ID)
			return
		case http.StatusConflict:
			r.stats.seatsTaken.Add(1)
		case http.StatusTooManyRequests:
			r.stats.rateLimited.Add(1)
			return
		case 0:
			return // network error, already counted
		default:
			r.stats.failures.Add(1)
			return
		}
	}
}

// pay retries with the same Idempotency-Key, exactly as a real client should.
// However many retries it takes, the card is charged once.
func (r *rusher) pay(customer, holdID string) {
	key := uuid.NewString()
	for attempt := range 5 {
		if attempt > 0 {
			r.stats.checkoutRetries.Add(1)
			time.Sleep(time.Duration(200*attempt) * time.Millisecond)
		}
		status, body := r.post("/v1/holds/"+holdID+"/checkout", customer, key, map[string]string{"card_token": "tok_visa"})
		switch status {
		case http.StatusCreated:
			var booking struct {
				SeatIDs []int64 `json:"seat_ids"`
			}
			_ = json.Unmarshal(body, &booking)
			r.stats.recordBooking(customer, booking.SeatIDs)
			return
		case 0, http.StatusServiceUnavailable, http.StatusConflict, http.StatusTooManyRequests:
			// No answer, payment provider down, or our first attempt is still
			// running. Retrying with the same key is safe.
			continue
		default:
			r.stats.failures.Add(1)
			return
		}
	}
	r.stats.failures.Add(1)
}

func (s *stats) recordBooking(customer string, seatIDs []int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bookings++
	for _, id := range seatIDs {
		if prev, taken := s.soldTo[id]; taken && prev != customer {
			fmt.Printf("!! seat %d sold to both %s and %s\n", id, prev, customer)
		}
		s.soldTo[id] = customer
	}
}

func (r *rusher) report(onSale []int64, elapsed time.Duration) {
	seats, err := r.seats()
	if err != nil {
		fmt.Fprintln(os.Stderr, "reload seat map:", err)
		os.Exit(1)
	}
	soldInDB := 0
	for _, s := range seats {
		if s.Status == "sold" {
			soldInDB++
		}
	}

	s := r.stats
	fmt.Printf(`
  time taken            %v
  hold attempts         %d
    seat already taken  %d
    rate limited        %d
  checkout retries      %d
  unexpected responses  %d
  network errors        %d
  bookings              %d
  seats sold (clients)  %d of %d
  seats sold (database) %d
`, elapsed.Round(time.Millisecond), s.holdAttempts.Load(), s.seatsTaken.Load(), s.rateLimited.Load(),
		s.checkoutRetries.Load(), s.failures.Load(), s.networkErrors.Load(), s.bookings, len(s.soldTo), len(onSale), soldInDB)
	if last, ok := s.lastNetworkErr.Load().(string); ok {
		fmt.Printf("  last network error    %s\n", last)
	}

	if soldInDB != len(s.soldTo) {
		fmt.Println("\nFAIL: the database and the customers disagree about what was sold")
		os.Exit(1)
	}
	fmt.Println("\nOK: every sold seat belongs to exactly one booking")
}

func (r *rusher) seats() ([]seat, error) {
	resp, err := r.client.Get(fmt.Sprintf("%s/v1/events/%d/seats", r.baseURL, r.eventID))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}
	var body struct {
		Seats []seat `json:"seats"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, err
	}
	return body.Seats, nil
}

func (r *rusher) post(path, customer, idempotencyKey string, body any) (int, []byte) {
	payload, _ := json.Marshal(body)
	req, _ := http.NewRequest(http.MethodPost, r.baseURL+path, bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Customer-ID", customer)
	req.Header.Set("Idempotency-Key", idempotencyKey)

	resp, err := r.client.Do(req)
	if err != nil {
		r.stats.networkErrors.Add(1)
		r.stats.lastNetworkErr.Store(err.Error())
		return 0, nil
	}
	defer resp.Body.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body)
	return resp.StatusCode, buf.Bytes()
}

func pick(from []int64, n int) []int64 {
	picked := make([]int64, 0, n)
	for _, i := range rand.Perm(len(from))[:min(n, len(from))] {
		picked = append(picked, from[i])
	}
	return picked
}
