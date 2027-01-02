// SPDX-License-Identifier: Apache-2.0

package telemetry

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/andhash/svcframe-runtime/egress"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"
)

// Run delegates to [egress.Manager.Run] and records one operation span
// and one client span per invocation of fn. Attempt outcomes reflect the
// callback's return value. The manager retains control of retries and limits.
func (i *Instrumentation) Run(ctx context.Context, manager *egress.Manager, policy, rawURL string, opt egress.Options, fn func(context.Context) error) error {
	start := time.Now()
	ctx, span := i.tracer.Start(ctx, "svcframe.egress.run")
	result := "panic"
	defer func() {
		attr := outcome(span, result)
		i.operations.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attr))
		span.End()
	}()

	n := 0
	err := manager.Run(ctx, policy, rawURL, opt, func(ctx context.Context) error {
		n++
		ctx, attempt := i.tracer.Start(ctx, "svcframe.egress.attempt", trace.WithSpanKind(trace.SpanKindClient),
			trace.WithAttributes(attribute.Int("svcframe.egress.attempt", n)))
		attemptResult := "panic"
		defer func() {
			attr := outcome(attempt, attemptResult)
			i.attempts.Add(ctx, 1, metric.WithAttributes(attr, attribute.Bool("retry", n > 1)))
			attempt.End()
		}()
		err := fn(context.WithValue(ctx, attemptKey{}, attempt))
		attemptResult = classify(err)
		return err
	})
	result = classify(err)
	return err
}

type attemptKey struct{}

// Do injects W3C Trace Context into a copy of req and delegates to [egress.Do].
// Build req with the callback context from [Instrumentation.Run]. Use the
// original egress.Do instead for destinations that should not receive context.
func Do(client *http.Client, req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	if trace.SpanContextFromContext(ctx).IsValid() {
		req = req.Clone(ctx)
		if req.Header == nil {
			req.Header = make(http.Header)
		}
		req.Header.Del("Tracestate")
		propagation.TraceContext{}.Inject(ctx, propagation.HeaderCarrier(req.Header))
	}
	resp, err := egress.Do(client, req)
	if span, ok := ctx.Value(attemptKey{}).(trace.Span); ok && resp != nil {
		span.SetAttributes(semconv.HTTPResponseStatusCode(resp.StatusCode))
	}
	return resp, err
}

// Keep request URLs, policy names and error text out of telemetry.
func classify(err error) string {
	switch {
	case err == nil:
		return "success"
	case errors.Is(err, egress.ErrQueueFull):
		return "queue_full"
	case errors.Is(err, egress.ErrQueueTimeout):
		return "queue_timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, egress.ErrServiceOpen):
		return "service_open"
	case errors.Is(err, egress.ErrOpen):
		return "open"
	case errors.Is(err, egress.ErrBusy):
		return "busy"
	case errors.Is(err, egress.ErrPolicy):
		return "policy"
	default:
		return "error"
	}
}

func outcome(span trace.Span, result string) attribute.KeyValue {
	attr := attribute.String("outcome", result)
	span.SetAttributes(attr)
	if result != "success" {
		span.SetStatus(codes.Error, "")
		span.SetAttributes(semconv.ErrorTypeKey.String(result))
	}
	return attr
}
