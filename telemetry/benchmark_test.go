// SPDX-License-Identifier: Apache-2.0

package telemetry_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/andhash/svcframe-runtime/egress"
	"github.com/andhash/svcframe-runtime/telemetry"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// Fill each route's 128-sample window before timing SDK collection.
// No HTTP round trips or Prometheus text encoding are included.
func BenchmarkObserveEgress(b *testing.B) {
	for _, hosts := range []int{1, 512} {
		b.Run(fmt.Sprintf("hosts=%d", hosts), func(b *testing.B) {
			m := manager(b)
			for n := range hosts {
				url := fmt.Sprintf("https://peer-%d.example", n)
				for range 128 {
					err := m.Run(b.Context(), "catalog", url, egress.Options{}, func(context.Context) error { return nil })
					if err != nil {
						b.Fatal(err)
					}
				}
			}
			reader := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			defer mp.Shutdown(context.Background())
			inst, err := telemetry.New(mp, nil)
			if err != nil {
				b.Fatal(err)
			}
			reg, err := inst.ObserveEgress(m)
			if err != nil {
				b.Fatal(err)
			}
			defer reg.Unregister()
			var data metricdata.ResourceMetrics
			b.ReportAllocs()
			for b.Loop() {
				if err := reader.Collect(b.Context(), &data); err != nil {
					b.Fatal(err)
				}
			}
			if len(data.ScopeMetrics) == 0 {
				b.Fatal("no metrics collected")
			}
		})
	}
}
