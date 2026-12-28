// SPDX-License-Identifier: Apache-2.0

package telemetry_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/andhash/svcframe-runtime/egress"
	"github.com/andhash/svcframe-runtime/telemetry"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

func manager(t testing.TB) *egress.Manager {
	t.Helper()
	m, err := egress.Open("", nil)
	if err != nil {
		t.Fatal(err)
	}
	view := m.View()
	view.Config.Enabled = true
	view.Config.RetryPerMinute = 1
	view.Config.Policies["catalog"] = egress.Policy{Mode: "system", Attempts: 2}
	if err := m.Apply(view.Revision, view.Config); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestTraceAcrossRetry(t *testing.T) {
	inst, metrics, rec := setup(t)
	m := manager(t)
	parents := make(chan string, 2)
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parents <- r.Header.Get("Traceparent")
		if len(parents) == 1 {
			http.Error(w, "secret", 503)
		}
	}))
	defer peer.Close()
	url := peer.URL + "/secret?api_key=secret"
	h := inst.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		err := inst.Run(r.Context(), m, "catalog", url, egress.Options{ReplaySafe: true}, func(ctx context.Context) error {
			req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
			if err != nil {
				return err
			}
			resp, err := telemetry.Do(peer.Client(), req)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			if req.Header.Get("Traceparent") != "" {
				t.Fatal("modified original request")
			}
			if resp.StatusCode != 200 {
				return errors.New("secret upstream error")
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}))
	const id = "4bf92f3577b34da6a3ce929d0e0e4736"
	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set("Traceparent", "00-"+id+"-00f067aa0ba902b7-01")
	h.ServeHTTP(httptest.NewRecorder(), r)
	spans := rec.Ended()
	if len(spans) != 4 || len(parents) != 2 {
		t.Fatalf("spans %d, requests %d", len(spans), len(parents))
	}
	op, server := spans[2], spans[3]
	if server.SpanKind() != trace.SpanKindServer || !server.Parent().IsRemote() || server.Parent().SpanID().String() != "00f067aa0ba902b7" ||
		op.Parent().SpanID() != server.SpanContext().SpanID() || op.Status().Code != codes.Unset {
		t.Fatal("wrong server or operation parent/status")
	}
	for n, span := range spans[:2] {
		if span.SpanKind() != trace.SpanKindClient || span.Parent().SpanID() != op.SpanContext().SpanID() ||
			span.SpanContext().TraceID().String() != id || <-parents != "00-"+id+"-"+span.SpanContext().SpanID().String()+"-01" {
			t.Errorf("wrong attempt context %d", n)
		}
	}
	if spans[0].Status().Code != codes.Error || spans[1].Status().Code != codes.Unset {
		t.Fatal("wrong attempt statuses")
	}
	data := scrape(t, metrics)
	sample(t, data, "svcframe_egress_operation_duration_seconds_count", "1", `outcome="success"`)
	sample(t, data, "svcframe_egress_attempts_total", "1", `outcome="error"`, `retry="false"`)
	sample(t, data, "svcframe_egress_attempts_total", "1", `outcome="success"`, `retry="true"`)
	checkPrivate(t, data, spans)
}

func TestEgressSnapshot(t *testing.T) {
	inst, metrics, _ := setup(t)
	m := manager(t)
	reg, err := inst.ObserveEgress(m)
	if err != nil {
		t.Fatal(err)
	}
	sample(t, scrape(t, metrics), "svcframe_egress_routes", "0", `state="closed"`)
	temporary := errors.New("temporary")
	for range 2 {
		err := m.Run(t.Context(), "catalog", "https://secret.example", egress.Options{ReplaySafe: true}, func(ctx context.Context) error {
			egress.Retry(ctx)
			return temporary
		})
		if err != temporary {
			t.Fatal(err)
		}
	}
	// Snapshot instruments include unwrapped operations. Scrapes and reloads
	// must not duplicate the denied retry or drop the current route.
	for range 2 {
		data := scrape(t, metrics)
		sample(t, data, "svcframe_egress_routes", "1", `state="closed"`)
		sample(t, data, "svcframe_egress_routes", "0", `state="open"`)
		sample(t, data, "svcframe_egress_suppressed_retries_total", "1")
		checkPrivate(t, data, nil)
		v := m.View()
		v.Config.Parallel++
		if err := m.Apply(v.Revision, v.Config); err != nil {
			t.Fatal(err)
		}
	}
	if err := reg.Unregister(); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(scrape(t, metrics), "svcframe_egress_") {
		t.Fatal("observer still registered")
	}
}

func TestRejectedAndCanceledOperations(t *testing.T) {
	inst, metrics, rec := setup(t)
	m := manager(t)
	run := func(ctx context.Context, policy string) error {
		return inst.Run(ctx, m, policy, "https://secret.example", egress.Options{}, func(context.Context) error {
			t.Fatal("unexpected attempt")
			return nil
		})
	}
	if err := run(t.Context(), "secret"); err != egress.ErrPolicy {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := run(ctx, "catalog"); err != context.Canceled {
		t.Fatal(err)
	}
	data := scrape(t, metrics)
	for _, result := range []string{"policy", "canceled"} {
		sample(t, data, "svcframe_egress_operation_duration_seconds_count", "1", fmt.Sprintf("outcome=%q", result))
	}
	if len(rec.Ended()) != 2 || strings.Contains(data, "svcframe_egress_attempts_total") {
		t.Fatal("spurious attempts")
	}
	checkPrivate(t, data, rec.Ended())
}

func TestConcurrentCollection(t *testing.T) {
	inst, metrics, _ := setup(t)
	m := manager(t)
	reg, err := inst.ObserveEgress(m)
	if err != nil {
		t.Fatal(err)
	}
	defer reg.Unregister()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 10 {
				err := inst.Run(t.Context(), m, "catalog", "https://example.org", egress.Options{}, func(context.Context) error { return nil })
				if err != nil {
					t.Error(err)
				}
			}
		})
	}
	for range 5 {
		scrape(t, metrics)
	}
	wg.Wait()
	sample(t, scrape(t, metrics), "svcframe_egress_attempts_total", "80", `retry="false"`)
}
