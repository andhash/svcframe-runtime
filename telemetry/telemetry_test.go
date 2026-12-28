// SPDX-License-Identifier: Apache-2.0

package telemetry_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/andhash/svcframe-runtime"
	"github.com/andhash/svcframe-runtime/telemetry"
	"github.com/andhash/svcframe-runtime/telemetry/prometheus"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func setup(t *testing.T) (*telemetry.Instrumentation, http.Handler, *tracetest.SpanRecorder) {
	t.Helper()
	reader, handler, err := prometheus.New()
	if err != nil {
		t.Fatal(err)
	}
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() {
		if err := tp.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
		if err := mp.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	inst, err := telemetry.New(mp, tp)
	if err != nil {
		t.Fatal(err)
	}
	return inst, handler, rec
}

func scrape(t *testing.T, h http.Handler) string {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Code != 200 {
		t.Fatalf("scrape returned %d: %s", w.Code, w.Body)
	}
	return w.Body.String()
}

func sample(t *testing.T, data, name, value string, labels ...string) {
	t.Helper()
	for line := range strings.Lines(data) {
		key, val, _ := strings.Cut(strings.TrimSpace(line), " ")
		if strings.SplitN(key, "{", 2)[0] != name || val != value {
			continue
		}
		match := true
		for _, label := range labels {
			match = match && strings.Contains(key, label)
		}
		if match {
			return
		}
	}
	t.Errorf("missing %s %v = %s in\n%s", name, labels, value, data)
}

func checkPrivate(t *testing.T, data string, spans []sdktrace.ReadOnlySpan) {
	t.Helper()
	if strings.Contains(data, "secret") {
		t.Errorf("sensitive metric: %s", data)
	}
	for _, span := range spans {
		fields := fmt.Sprint(span.Name(), span.Attributes(), span.Status(), span.Events())
		if strings.Contains(fields, "secret") {
			t.Errorf("sensitive span: %s", fields)
		}
	}
}

func TestHTTP(t *testing.T) {
	inst, metrics, rec := setup(t)
	_, isolated, _ := setup(t)
	app := http.NewServeMux()
	app.HandleFunc("GET /items/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("id") != "secret" || !trace.SpanContextFromContext(r.Context()).IsValid() {
			t.Fatal("missing route parameter or server span")
		}
		if _, ok := w.(http.Flusher); !ok {
			t.Fatal("lost http.Flusher")
		}
		sample(t, scrape(t, metrics), "http_server_active_requests", "1")
		fmt.Fprint(w, "secret")
	})
	rt := svcframe.Runtime{Ready: func() bool { return false }}
	h := inst.Handler(rt.Handler(app))
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{"GET", "/items/secret?key=secret", 200},
		{"GET", "/readyz", 503},
		{"HEAD", "/livez", 200},
		{"secret", "/unknown/secret", 404},
	} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(tc.method, tc.path, nil)
		r.Header.Set("Authorization", "Bearer secret")
		h.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Errorf("status %d for %s", w.Code, tc.path)
		}
	}
	data := scrape(t, metrics)
	const duration = "http_server_request_duration_seconds_count"
	sample(t, data, duration, "1", `http_route="/items/{id}"`, `http_response_status_code="200"`)
	sample(t, data, duration, "1", `http_route="/readyz"`, `error_type="503"`)
	sample(t, data, duration, "1", `http_route="/livez"`, `http_request_method="HEAD"`)
	sample(t, data, duration, "1", `http_request_method="_OTHER"`, `http_response_status_code="404"`)
	sample(t, data, "http_server_active_requests", "0", `http_request_method="GET"`)
	if strings.Contains(scrape(t, isolated), "http_server_") {
		t.Error("shared registry")
	}
	spans := rec.Ended()
	if len(spans) != 4 || spans[0].Name() != "GET /items/{id}" || spans[1].Status().Code != codes.Error || spans[3].Status().Code != codes.Unset {
		t.Fatalf("unexpected server spans: %v", spans)
	}
	checkPrivate(t, data, spans)
}

func TestConnectRedirectOmitsPath(t *testing.T) {
	inst, metrics, rec := setup(t)
	mux := http.NewServeMux()
	mux.Handle("CONNECT /tunnel/{id}/", http.NotFoundHandler())
	w := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/tunnel/secret", nil)
	req.Method = "CONNECT"
	inst.Handler(mux).ServeHTTP(w, req)
	if w.Code < 300 || w.Code >= 400 {
		t.Fatalf("expected redirect, got %d", w.Code)
	}
	checkPrivate(t, scrape(t, metrics), rec.Ended())
}

func TestHandlerPanic(t *testing.T) {
	inst, metrics, rec := setup(t)
	h := inst.Handler(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("secret") }))
	func() {
		defer func() {
			if recover() != "secret" {
				t.Fatal("panic changed")
			}
		}()
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil))
	}()
	data := scrape(t, metrics)
	sample(t, data, "http_server_active_requests", "0")
	sample(t, data, "http_server_request_duration_seconds_count", "1", `error_type="panic"`)
	spans := rec.Ended()
	if len(spans) != 1 || spans[0].Status().Code != codes.Error {
		t.Fatal("panic span missing")
	}
	checkPrivate(t, data, spans)
}

func TestOTelWithoutPrometheusOrTracing(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer mp.Shutdown(context.Background())
	inst, err := telemetry.New(mp, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := inst.Handler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) }))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/", nil))
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name == "http.server.request.duration" && m.Unit == "s" {
				histogram := m.Data.(metricdata.Histogram[float64])
				if len(histogram.DataPoints) == 1 && histogram.DataPoints[0].Count == 1 {
					return
				}
			}
		}
	}
	t.Fatalf("missing OpenTelemetry histogram: %v", data)
}
