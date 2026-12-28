// SPDX-License-Identifier: Apache-2.0

// Package prometheus exposes OpenTelemetry metrics to Prometheus.
//
// Attach the reader from [New] to your meter provider and pass the provider
// to [telemetry.New]. Register the returned HTTP handler on a protected route.
//
// [telemetry.New]: https://pkg.go.dev/github.com/andhash/svcframe-runtime/telemetry#New
package prometheus

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	exporter "go.opentelemetry.io/otel/exporters/prometheus"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

// New returns an OpenTelemetry reader and its scrape handler. Install the
// reader on one MeterProvider with sdkmetric.WithReader. The handler exposes
// that provider's metrics in a private registry. The caller chooses the route
// and controls access.
func New() (sdkmetric.Reader, http.Handler, error) {
	registry := prometheus.NewRegistry()
	reader, err := exporter.New(exporter.WithRegisterer(registry), exporter.WithoutTargetInfo())
	if err != nil {
		return nil, nil, err
	}
	return reader, promhttp.HandlerFor(registry, promhttp.HandlerOpts{}), nil
}
