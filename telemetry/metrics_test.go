// SPDX-License-Identifier: Apache-2.0

package telemetry_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/andhash/svcframe-runtime/egress"
	"github.com/andhash/svcframe-runtime/telemetry"
	"github.com/andhash/svcframe-runtime/telemetry/prometheus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

const destination = "https://secret.example/secret"

// Install both readers on one provider. Check raw SDK points as well as
// the names, units and labels an actual Prometheus client sees.
type readers struct {
	*telemetry.Instrumentation
	sdk     *sdkmetric.ManualReader
	handler http.Handler
	reg     metric.Registration
}

func observe(t *testing.T, m *egress.Manager) readers {
	t.Helper()
	prom, handler, err := prometheus.New()
	if err != nil {
		t.Fatal(err)
	}
	sdk := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdk), sdkmetric.WithReader(prom))
	t.Cleanup(func() {
		if err := mp.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	inst, err := telemetry.New(mp, nil)
	if err != nil {
		t.Fatal(err)
	}
	reg, err := inst.ObserveEgress(m)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := reg.Unregister(); err != nil {
			t.Error(err)
		}
	})
	return readers{inst, sdk, handler, reg}
}

type snapshot struct {
	metrics map[string]metricdata.Metrics
	prom    string
}

func (r readers) collect(t *testing.T) snapshot {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := r.sdk.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	s := snapshot{make(map[string]metricdata.Metrics), scrape(t, r.handler)}
	checkPrivate(t, s.prom, nil)
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if strings.Contains(fmt.Sprint(m.Data), "secret") {
				t.Fatalf("sensitive metric %s", m.Name)
			}
			s.metrics[m.Name] = m
		}
	}
	return s
}

func (s snapshot) check(t *testing.T, name, suffix, want string, labels ...string) {
	t.Helper()
	key := "svcframe.egress." + name
	m, ok := s.metrics[key]
	if !ok {
		t.Fatalf("missing SDK metric %s", key)
	}
	var attrs []attribute.KeyValue
	var match []string
	for i := 0; i < len(labels); i += 2 {
		attrs = append(attrs, attribute.String(labels[i], labels[i+1]))
		match = append(match, fmt.Sprintf("%s=%q", labels[i], labels[i+1]))
	}
	set := attribute.NewSet(attrs...)
	var got []string
	switch points := m.Data.(type) {
	case metricdata.Sum[int64]:
		if suffix != "_total" || !points.IsMonotonic || points.Temporality != metricdata.CumulativeTemporality {
			t.Fatalf("unexpected sum %s", key)
		}
		for _, p := range points.DataPoints {
			if p.Attributes.Equals(&set) {
				got = append(got, fmt.Sprint(p.Value))
			}
		}
	case metricdata.Gauge[int64]:
		if suffix != "" {
			t.Fatalf("unexpected integer gauge %s", key)
		}
		for _, p := range points.DataPoints {
			if p.Attributes.Equals(&set) {
				got = append(got, fmt.Sprint(p.Value))
			}
		}
	case metricdata.Gauge[float64]:
		if suffix == "_total" || (suffix == "_seconds") != (m.Unit == "s") {
			t.Fatalf("unexpected gauge or unit %s %q", key, m.Unit)
		}
		for _, p := range points.DataPoints {
			if p.Attributes.Equals(&set) {
				got = append(got, fmt.Sprint(p.Value))
			}
		}
	default:
		t.Fatalf("unexpected type for %s: %T", key, m.Data)
	}
	if len(got) != 1 || got[0] != want {
		t.Errorf("SDK %s %v = %v, want %s", key, match, got, want)
	}
	sample(t, s.prom, strings.ReplaceAll(key, ".", "_")+suffix, want, match...)
}

func TestObserveMixedBudgets(t *testing.T) {
	m := manager(t)
	rev, b := m.RelativeBudgets()
	b.Hedge = &egress.RelativeBudget{Percent: 0}
	if err := m.ApplyRelativeBudgets(rev, b); err != nil {
		t.Fatal(err)
	}
	r := observe(t, m)
	s := r.collect(t)
	s.check(t, "budget.capacity", "", "1", "kind", "retry", "mode", "fixed")
	s.check(t, "budget.capacity", "", "10", "kind", "hedge", "mode", "relative")
	s.check(t, "budget.ratio", "", "0", "kind", "hedge", "mode", "relative")
	s.check(t, "budget.available", "", "0", "kind", "hedge", "mode", "relative")
}

// Reject an instrument halfway through registration.
type failingProvider struct{ metric.MeterProvider }
type failingMeter struct{ metric.Meter }

func (p failingProvider) Meter(name string, opts ...metric.MeterOption) metric.Meter {
	return failingMeter{p.MeterProvider.Meter(name, opts...)}
}

var errInstrument = errors.New("instrument unavailable")

func (failingMeter) Float64ObservableGauge(string, ...metric.Float64ObservableGaugeOption) (metric.Float64ObservableGauge, error) {
	return nil, errInstrument
}

func TestObserveRegistrationFailure(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer mp.Shutdown(context.Background())
	inst, err := telemetry.New(failingProvider{mp}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if reg, err := inst.ObserveEgress(nil); reg != nil || err == nil {
		t.Fatal("accepted nil manager")
	}
	if reg, err := inst.ObserveEgress(manager(t)); reg != nil || !errors.Is(err, errInstrument) {
		t.Fatalf("registration %v, error %v", reg, err)
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil || len(data.ScopeMetrics) != 0 {
		t.Fatalf("partial registration %v, error %v", data.ScopeMetrics, err)
	}
}

func TestObserveAIMD(t *testing.T) {
	m := manager(t)
	r := observe(t, m)
	r.collect(t).check(t, "aimd.enabled", "", "0")
	rev, cfg := m.Configuration()
	cfg.AIMD = egress.AIMDConfig{Enabled: true, SuccessThreshold: 1}
	if err := m.ApplyConfiguration(rev, cfg); err != nil {
		t.Fatal(err)
	}
	err := m.Run(t.Context(), "catalog", destination, egress.Options{}, func(ctx context.Context) error {
		egress.BodyError(ctx, context.DeadlineExceeded)
		return context.DeadlineExceeded
	})
	if err != context.DeadlineExceeded {
		t.Fatal(err)
	}
	for _, url := range []string{destination, "https://other.example"} {
		if err := m.Run(t.Context(), "catalog", url, egress.Options{}, func(context.Context) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	s := r.collect(t)
	s.check(t, "aimd.enabled", "", "1")
	s.check(t, "aimd.limit", "", "5", "stat", "min")
	s.check(t, "aimd.limit", "", "8", "stat", "max")
	s.check(t, "aimd.limit", "", "13", "stat", "sum")
	s.check(t, "aimd.limited_destinations", "", "1")
	s.check(t, "aimd.adjustments", "_total", "1", "direction", "increase")
	s.check(t, "aimd.adjustments", "_total", "1", "direction", "decrease")
}

func TestObserveHedgesAndBudgets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := manager(t)
		r := observe(t, m)
		rev, _ := m.RelativeBudgets()
		if err := m.ApplyRelativeBudgets(rev, egress.RelativeBudgets{
			Retry: &egress.RelativeBudget{Percent: 25, Burst: 2},
			Hedge: &egress.RelativeBudget{Percent: 50, Burst: 3},
		}); err != nil {
			t.Fatal(err)
		}

		// Primary 1 lacks retry credit. Primary 2 can afford a winning
		// hedge. Primary 3 cannot. Primary 4 can spend one retry token.
		retry := func() {
			temporary := errors.New("secret")
			err := m.Run(t.Context(), "catalog", destination, egress.Options{ReplaySafe: true}, func(ctx context.Context) error {
				egress.Retry(ctx)
				return temporary
			})
			if err != temporary {
				t.Fatal(err)
			}
		}
		retry()
		for range 2 {
			var calls atomic.Int32
			_, err := egress.RunHedged(t.Context(), m, "catalog", destination, egress.Options{ReplaySafe: true}, time.Millisecond, func(ctx context.Context) (int, error) {
				if calls.Add(1) == 1 {
					time.Sleep(3 * time.Millisecond)
				}
				return 1, nil
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		s := r.collect(t)
		s.check(t, "budget.ratio", "", "0.25", "kind", "retry", "mode", "relative")
		s.check(t, "budget.ratio", "", "0.5", "kind", "hedge", "mode", "relative")
		s.check(t, "budget.capacity", "", "2", "kind", "retry", "mode", "relative")
		s.check(t, "budget.capacity", "", "3", "kind", "hedge", "mode", "relative")
		s.check(t, "budget.available", "", "0.75", "kind", "retry", "mode", "relative")
		s.check(t, "budget.available", "", "0.5", "kind", "hedge", "mode", "relative")
		s.check(t, "budget.spent", "_total", "0", "kind", "retry")
		s.check(t, "budget.exhausted_destinations", "", "1", "kind", "hedge", "mode", "relative")
		retry()
		for range 2 {
			s = r.collect(t)
			s.check(t, "hedges.started", "_total", "1")
			s.check(t, "hedges.won", "_total", "1")
			s.check(t, "suppressed_retries", "_total", "2")
			for _, kind := range []string{"retry", "hedge"} {
				s.check(t, "budget.spent", "_total", "1", "kind", kind)
				s.check(t, "budget.denied", "_total", "1", "kind", kind)
			}
			s.check(t, "budget.available", "", "0", "kind", "retry", "mode", "relative")
		}
		rev, _ = m.RelativeBudgets()
		if err := m.ApplyRelativeBudgets(rev, egress.RelativeBudgets{}); err != nil {
			t.Fatal(err)
		}
		s = r.collect(t)
		if strings.Contains(s.prom, `mode="relative"`) || strings.Contains(s.prom, "svcframe_egress_budget_ratio{") {
			t.Fatal("stale relative series")
		}
		for _, kind := range []string{"retry", "hedge"} {
			s.check(t, "budget.available", "", "1", "kind", kind, "mode", "fixed")
			s.check(t, "budget.denied", "_total", "1", "kind", kind)
		}
	})
}

func TestObserveQueueSheddingAndExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := manager(t)
		v := m.View()
		v.Config.Parallel = 1
		if err := m.Apply(v.Revision, v.Config); err != nil {
			t.Fatal(err)
		}
		rev, _ := m.Admission()
		if err := m.ApplyAdmission(rev, egress.AdmissionConfig{MaxQueued: 2, MaxQueuedPerHost: 1, MaxQueueWaitMS: 125, IdleTTLSeconds: 2}); err != nil {
			t.Fatal(err)
		}
		r := observe(t, m)
		// Hold the only destination slot until the queued attempt times out.
		release := make(chan struct{})
		held := make(chan error, 1)
		go func() {
			held <- m.Run(t.Context(), "catalog", destination, egress.Options{}, func(context.Context) error { <-release; return nil })
		}()
		synctest.Wait()
		run := func() error {
			return r.Run(t.Context(), m, "catalog", destination, egress.Options{}, func(context.Context) error {
				return errors.New("unexpected callback")
			})
		}
		queued := make(chan error, 1)
		go func() { queued <- run() }()
		synctest.Wait()
		s := r.collect(t)
		s.check(t, "destinations", "", "1")
		s.check(t, "in_flight", "", "1")
		s.check(t, "queue.waiting", "", "1")
		s.check(t, "queue.limit", "", "2", "scope", "manager")
		s.check(t, "queue.limit", "", "1", "scope", "destination")
		s.check(t, "queue.wait_limit", "_seconds", "0.125")
		s.check(t, "idle_ttl", "_seconds", "2")
		s.check(t, "shed_when_busy", "", "0")
		if err := run(); !errors.Is(err, egress.ErrQueueFull) {
			t.Fatal(err)
		}
		if err := <-queued; !errors.Is(err, egress.ErrQueueTimeout) {
			t.Fatal(err)
		}
		s = r.collect(t)
		s.check(t, "queue.waiting", "", "0")
		s.checkWaits(t, map[string]float64{"queue_timeout": .125})
		for _, reason := range []string{"queue_full", "queue_timeout"} {
			s.check(t, "load_shed", "_total", "1", "reason", reason)
			sample(t, s.prom, "svcframe_egress_operation_duration_seconds_count", "1", fmt.Sprintf("outcome=%q", reason))
		}
		rev, _ = m.Admission()
		if err := m.ApplyAdmission(rev, egress.AdmissionConfig{ShedWhenBusy: true, IdleTTLSeconds: 2}); err != nil {
			t.Fatal(err)
		}
		if err := run(); !errors.Is(err, egress.ErrQueueFull) {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Second)
		s = r.collect(t)
		s.check(t, "shed_when_busy", "", "1")
		s.check(t, "evictions", "_total", "0")
		close(release)
		if err := <-held; err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Second)
		for range 2 {
			s = r.collect(t)
			s.check(t, "in_flight", "", "0")
			s.check(t, "destinations", "", "0")
			s.check(t, "routes", "", "0", "state", "closed")
			s.check(t, "evictions", "_total", "1")
			s.check(t, "load_shed", "_total", "2", "reason", "queue_full")
			s.check(t, "load_shed", "_total", "1", "reason", "queue_timeout")
		}
	})
}
