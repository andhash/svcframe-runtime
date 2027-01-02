// SPDX-License-Identifier: Apache-2.0

// Command service demonstrates a protected scrape endpoint and a traced
// outbound retry entirely on loopback.
package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/andhash/svcframe-runtime"
	"github.com/andhash/svcframe-runtime/egress"
	"github.com/andhash/svcframe-runtime/telemetry"
	"github.com/andhash/svcframe-runtime/telemetry/prometheus"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	reader, scrape, err := prometheus.New()
	if err != nil {
		return err
	}
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer mp.Shutdown(context.Background())
	stdout, err := stdouttrace.New()
	if err != nil {
		return err
	}
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(stdout))
	defer tp.Shutdown(context.Background())
	inst, err := telemetry.New(mp, tp)
	if err != nil {
		return err
	}

	m, err := egress.Open("", nil)
	if err != nil {
		return err
	}
	rev, cfg := m.Configuration()
	cfg.Enabled = true
	cfg.Policies["catalog"] = egress.Policy{Mode: "system", Attempts: 2}
	cfg.AIMD = egress.AIMDConfig{Enabled: true}
	if err := m.ApplyConfiguration(rev, cfg); err != nil {
		return err
	}
	// Count the first 503 while keeping the circuit closed for the retry.
	rev, _ = m.ServiceBreaker()
	if err := m.ApplyServiceBreaker(rev, egress.ServiceBreakerConfig{Enabled: true, FailureThreshold: 2}); err != nil {
		return err
	}
	rev, _ = m.AIMDRecovery()
	if err := m.ApplyAIMDRecovery(rev, egress.AIMDRecoveryConfig{Enabled: true, SuccessThreshold: 1}); err != nil {
		return err
	}
	rev, admission := m.Admission()
	admission.MaxQueuedPerHost = 16
	admission.MaxQueueWaitMS = 250
	admission.IdleTTLSeconds = 60
	if err := m.ApplyAdmission(rev, admission); err != nil {
		return err
	}
	reg, err := inst.ObserveEgress(m)
	if err != nil {
		return err
	}
	defer reg.Unregister()

	// Only the very first call to the demo upstream fails.
	var seen atomic.Bool
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !seen.Swap(true) {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer peer.Close()
	app := http.NewServeMux()
	app.HandleFunc("GET /items/{id}", func(w http.ResponseWriter, r *http.Request) {
		opts := egress.Options{ReplaySafe: true}
		err := inst.Run(r.Context(), m, "catalog", peer.URL, opts, func(ctx context.Context) error {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, peer.URL, nil)
			if err != nil {
				return err
			}
			resp, err := telemetry.Do(peer.Client(), req)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				return fmt.Errorf("catalog status %d", resp.StatusCode)
			}
			return nil
		})
		if err != nil {
			http.Error(w, "catalog unavailable", http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	// Keep scrapes out of the service's latency and request metrics.
	root := http.NewServeMux()
	access := svcframe.AccessPolicy{InternalToken: os.Getenv("SERVICE_READ_TOKEN")}
	access.Register(root, "GET /metrics", svcframe.Internal, scrape.ServeHTTP)
	root.Handle("/", inst.Handler(svcframe.Runtime{}.Handler(app)))
	srv := svcframe.Server("127.0.0.1:18081", root)
	log.Printf("Listening on http://%s", srv.Addr)
	return svcframe.Serve(ctx, srv, 10*time.Second)
}
