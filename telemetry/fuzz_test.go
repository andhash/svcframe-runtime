// SPDX-License-Identifier: Apache-2.0

package telemetry_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/andhash/svcframe-runtime/telemetry"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// Unrecognized methods and malformed trace headers must not produce
// unbounded span names or change how the application handles a request.
func FuzzHandler(f *testing.F) {
	f.Add("GET", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	f.Add("POST", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00")
	f.Add("CONNECT", "")
	f.Add("custom", "invalid")
	f.Fuzz(func(t *testing.T, method, parent string) {
		if len(method) > 256 || len(parent) > 1024 {
			return
		}
		rec := tracetest.NewSpanRecorder()
		// Record a span even when the incoming parent is unsampled.
		tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()), sdktrace.WithSpanProcessor(rec))
		defer tp.Shutdown(context.Background())
		inst, err := telemetry.New(nil, tp)
		if err != nil {
			t.Fatal(err)
		}
		mux := http.NewServeMux()
		mux.HandleFunc("/items/{id}", func(w http.ResponseWriter, r *http.Request) {
			if r.Method != method || r.PathValue("id") != "123" {
				t.Fatal("handler input changed")
			}
			w.WriteHeader(http.StatusNoContent)
		})
		r := httptest.NewRequest("GET", "/items/123", nil)
		r.Method = method
		r.Header.Set("Traceparent", parent)
		w := httptest.NewRecorder()
		inst.Handler(mux).ServeHTTP(w, r)
		if w.Code != http.StatusNoContent {
			t.Fatalf("status %d", w.Code)
		}
		spans := rec.Ended()
		if len(spans) != 1 {
			t.Fatalf("ended spans: %d", len(spans))
		}
		want := "HTTP /items/{id}"
		switch method {
		case "GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "TRACE", "QUERY":
			want = method + " /items/{id}"
		case "CONNECT":
			want = "CONNECT"
		}
		if got := spans[0].Name(); got != want {
			t.Fatalf("span name %q, want %q", got, want)
		}
	})
}
