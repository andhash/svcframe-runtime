// SPDX-License-Identifier: Apache-2.0

// Package telemetry instruments SvcFrame HTTP handlers and egress operations
// with OpenTelemetry. Applications own the providers and their shutdown.
//
// Use [New] to connect the providers. Wrap the service with [Instrumentation.Handler]
// and call [Instrumentation.Run] for outbound operations. Use [Do] to propagate
// W3C Trace Context to trusted destinations. [Instrumentation.ObserveEgress]
// collects route and HTTP service breaker states, half-open probe outcomes,
// AIMD recovery, hedging, budgets, queue wait durations, load shedding and
// idle expiry directly from a manager, including unwrapped calls.
//
// The [prometheus subpackage] exposes metrics through a private registry.
//
// [prometheus subpackage]: https://pkg.go.dev/github.com/andhash/svcframe-runtime/telemetry/prometheus
package telemetry

import (
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/semconv/v1.45.0/httpconv"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

const scope = "github.com/andhash/svcframe-runtime/telemetry"

// Instrumentation can be shared by concurrent handlers and operations.
type Instrumentation struct {
	tracer     trace.Tracer
	meter      metric.Meter
	active     httpconv.ServerActiveRequests
	duration   httpconv.ServerRequestDuration
	operations metric.Float64Histogram
	attempts   metric.Int64Counter
}

// New uses the supplied providers without changing global OpenTelemetry state.
// Pass nil for either provider to disable recording that signal.
func New(metrics metric.MeterProvider, traces trace.TracerProvider) (*Instrumentation, error) {
	if metrics == nil {
		metrics = metricnoop.NewMeterProvider()
	}
	if traces == nil {
		traces = tracenoop.NewTracerProvider()
	}
	m := metrics.Meter(scope)
	active, err := httpconv.NewServerActiveRequests(m)
	if err != nil {
		return nil, err
	}
	duration, err := httpconv.NewServerRequestDuration(m)
	if err != nil {
		return nil, err
	}
	operations, err := m.Float64Histogram("svcframe.egress.operation.duration",
		metric.WithDescription("Duration of outbound operations including queueing and retries."),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60))
	if err != nil {
		return nil, err
	}
	attempts, err := m.Int64Counter("svcframe.egress.attempts",
		metric.WithDescription("Outbound attempt callbacks completed, including retries."))
	if err != nil {
		return nil, err
	}
	return &Instrumentation{
		tracer: traces.Tracer(scope), meter: m, active: active, duration: duration,
		operations: operations, attempts: attempts,
	}, nil
}
