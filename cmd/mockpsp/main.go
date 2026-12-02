// Command mockpsp runs a fake payment provider for local development and load
// tests. Make it slow or flaky to watch the booking service's timeouts,
// retries and circuit breaker at work:
//
//	mockpsp -failure-rate 0.3 -latency 200ms
package main

import (
	"flag"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/paperrollbot/boxoffice/internal/mockpsp"
)

func main() {
	addr := flag.String("addr", ":8081", "listen address")
	failureRate := flag.Float64("failure-rate", 0, "fraction of requests (0-1) answered with 503")
	latency := flag.Duration("latency", 50*time.Millisecond, "base latency added to every request, plus jitter")
	flag.Parse()

	psp := mockpsp.New(mockpsp.Config{FailureRate: *failureRate, Latency: *latency})
	slog.Info("mock payment provider listening", "addr", *addr, "failure_rate", *failureRate, "latency", *latency)

	server := &http.Server{Addr: *addr, Handler: psp.Handler(), ReadHeaderTimeout: 5 * time.Second}
	if err := server.ListenAndServe(); err != nil {
		slog.Error("mockpsp stopped", "err", err)
		os.Exit(1)
	}
}
