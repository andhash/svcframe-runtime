// SPDX-License-Identifier: Apache-2.0

package telemetry

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/felixge/httpsnoop"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/semconv/v1.45.0/httpconv"
	"go.opentelemetry.io/otel/trace"
)

// Handler starts a server span from W3C Trace Context and measures request
// duration and concurrency. Wrap Runtime.Handler to include the probes.
// Route labels use only the matched ServeMux pattern. Never put request
// values in Request.Pattern.
func (i *Instrumentation) Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method := httpconv.RequestMethodAttr(r.Method)
		switch method {
		case httpconv.RequestMethodConnect, httpconv.RequestMethodDelete, httpconv.RequestMethodGet,
			httpconv.RequestMethodHead, httpconv.RequestMethodOptions, httpconv.RequestMethodPatch,
			httpconv.RequestMethodPost, httpconv.RequestMethodPut, httpconv.RequestMethodQuery, httpconv.RequestMethodTrace:
		default:
			method = httpconv.RequestMethodOther
		}
		name := string(method)
		if method == httpconv.RequestMethodOther {
			name = "HTTP"
		}
		scheme := "http"
		if r.TLS != nil {
			scheme = "https"
		}
		ctx := propagation.TraceContext{}.Extract(r.Context(), propagation.HeaderCarrier(r.Header))
		ctx, span := i.tracer.Start(ctx, name, trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(semconv.HTTPRequestMethodKey.String(string(method)), semconv.URLScheme(scheme)))
		r = r.WithContext(ctx)
		i.active.Add(ctx, 1, method, scheme)
		var response httpsnoop.Metrics
		completed := false
		defer func() {
			i.active.Add(ctx, -1, method, scheme)
			var attrs []attribute.KeyValue
			// A ServeMux pattern may include a method and a literal host.
			// CONNECT redirects can put the actual path in Pattern.
			if pos := strings.IndexByte(r.Pattern, '/'); pos >= 0 && method != httpconv.RequestMethodConnect {
				route := r.Pattern[pos:]
				attrs = append(attrs, semconv.HTTPRoute(route))
				span.SetName(name + " " + route)
			}
			if completed && response.Code == 0 {
				response.Code = http.StatusOK
			}
			if response.Code != 0 {
				attrs = append(attrs, semconv.HTTPResponseStatusCode(response.Code))
			}
			var failure string
			if !completed {
				failure = "panic"
			} else if response.Code >= 500 {
				failure = strconv.Itoa(response.Code)
			}
			if failure != "" {
				attrs = append(attrs, semconv.ErrorTypeKey.String(failure))
				span.SetStatus(codes.Error, "")
			}
			span.SetAttributes(attrs...)
			i.duration.Record(ctx, response.Duration.Seconds(), method, scheme, attrs...)
			// End indirectly so the SDK cannot record a propagating panic's value.
			span.End()
		}()
		response.CaptureMetrics(w, func(w http.ResponseWriter) { next.ServeHTTP(w, r) })
		completed = true
	})
}
