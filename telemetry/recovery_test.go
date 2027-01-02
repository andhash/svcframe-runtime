// SPDX-License-Identifier: Apache-2.0

package telemetry_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/andhash/svcframe-runtime/egress"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestObserveServiceBreaker(t *testing.T) {
	m := manager(t)
	r := observe(t, m)
	r.collect(t).check(t, "service_breaker.enabled", "", "0")
	rev, _ := m.ServiceBreaker()
	if err := m.ApplyServiceBreaker(rev, egress.ServiceBreakerConfig{Enabled: true, FailureThreshold: 1, RecoveryThreshold: 2, CooldownMS: 5}); err != nil {
		t.Fatal(err)
	}
	var status atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(int(status.Load())) }))
	defer srv.Close()
	url := srv.URL + "/secret?token=secret"
	call := func(code int, during func()) {
		t.Helper()
		status.Store(int32(code))
		if rows := m.ServiceCircuits(); len(rows) > 0 {
			time.Sleep(time.Until(rows[0].Until))
		}
		err := m.Run(t.Context(), "catalog", url, egress.Options{}, func(ctx context.Context) error {
			if during != nil {
				during()
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
			if err != nil {
				return err
			}
			resp, err := egress.Do(srv.Client(), req)
			if err != nil {
				return err
			}
			return resp.Body.Close() // intentionally accept all HTTP statuses
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	call(503, nil)
	s := r.collect(t)
	s.check(t, "service_breaker.enabled", "", "1")
	s.check(t, "service_breaker.circuits", "", "1", "state", "open")
	s.check(t, "routes", "", "1", "state", "closed")
	s.check(t, "service_breaker.openings", "_total", "1")
	call(404, func() {
		// A second operation is refused while the first probe owns the circuit.
		err := r.Run(t.Context(), m, "catalog", url, egress.Options{}, func(context.Context) error { panic("unexpected attempt") })
		if err != egress.ErrServiceOpen {
			t.Fatal(err)
		}
		s := r.collect(t)
		s.check(t, "service_breaker.circuits", "", "1", "state", "half_open")
		s.check(t, "probes.in_flight", "", "1", "scope", "service")
		s.check(t, "probes.started", "_total", "1", "scope", "service")
		s.check(t, "service_breaker.rejected", "_total", "1")
		sample(t, s.prom, "svcframe_egress_operation_duration_seconds_count", "1", `outcome="service_open"`)
	})
	call(503, nil)
	call(204, nil)
	r.collect(t).check(t, "service_breaker.recoveries", "_total", "0")
	call(200, nil)
	s = r.collect(t)
	s.check(t, "service_breaker.circuits", "", "1", "state", "closed")
	s.check(t, "service_breaker.recoveries", "_total", "1")
	s.check(t, "probes.in_flight", "", "0", "scope", "service")
	call(500, nil)
	call(204, func() {
		rev, _ := m.ServiceBreaker()
		if err := m.ApplyServiceBreaker(rev, egress.ServiceBreakerConfig{}); err != nil {
			t.Fatal(err)
		}
	})
	for range 2 {
		s = r.collect(t)
		s.check(t, "service_breaker.enabled", "", "0")
		s.check(t, "service_breaker.circuits", "", "0", "state", "closed")
		s.check(t, "service_breaker.failures", "_total", "3")
		s.check(t, "service_breaker.openings", "_total", "3")
		s.check(t, "service_breaker.rejected", "_total", "1")
		s.check(t, "service_breaker.recoveries", "_total", "1")
		s.check(t, "probes.started", "_total", "0", "scope", "route")
		s.check(t, "probes.started", "_total", "5", "scope", "service")
		s.check(t, "probes.in_flight", "", "0", "scope", "service")
		for outcome, want := range map[string]string{"failure": "1", "success": "2", "neutral": "1", "canceled": "0", "discarded": "1"} {
			s.check(t, "probes.completed", "_total", want, "scope", "service", "outcome", outcome)
		}
		if strings.Contains(s.prom, srv.Listener.Addr().String()) || strings.Contains(s.prom, "catalog") {
			t.Fatal("leaked destination or policy")
		}
	}
}

func TestObserveRouteProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := manager(t)
		v := m.View()
		p := v.Config.Policies["catalog"]
		p.Breaker = egress.Breaker{Failure: 1, Recovery: 1, Cooldown: 1, MaxCooldown: 2}
		v.Config.Policies["catalog"] = p
		if err := m.Apply(v.Revision, v.Config); err != nil {
			t.Fatal(err)
		}
		r := observe(t, m)
		err := m.Run(t.Context(), "catalog", destination, egress.Options{}, func(ctx context.Context) error {
			egress.BodyError(ctx, syscall.ECONNRESET)
			return syscall.ECONNRESET
		})
		if err != syscall.ECONNRESET {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		_, err = egress.RunHedged(t.Context(), m, "catalog", destination, egress.Options{ReplaySafe: true}, time.Millisecond, func(ctx context.Context) (int, error) {
			s := r.collect(t)
			s.check(t, "probes.in_flight", "", "1", "scope", "route")
			s.check(t, "probes.in_flight", "", "0", "scope", "service")
			egress.BodyError(ctx, context.Canceled)
			return 0, context.Canceled
		})
		if err != context.Canceled {
			t.Fatal(err)
		}
		s := r.collect(t)
		s.check(t, "probes.in_flight", "", "0", "scope", "route")
		s.check(t, "probes.completed", "_total", "1", "scope", "route", "outcome", "canceled")
		s.check(t, "probes.started", "_total", "1", "scope", "route")
	})
}

func TestObserveAIMDRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := manager(t)
		r := observe(t, m)
		rev, _ := m.AIMDRecovery()
		if err := m.ApplyAIMDRecovery(rev, egress.AIMDRecoveryConfig{Enabled: true, SuccessThreshold: 1}); err != nil {
			t.Fatal(err)
		}
		r.collect(t).check(t, "aimd.recovery.enabled", "", "0")
		rev, c := m.Configuration()
		c.AIMD = egress.AIMDConfig{Enabled: true, SuccessThreshold: 2}
		if err := m.ApplyConfiguration(rev, c); err != nil {
			t.Fatal(err)
		}
		run := func(err error) {
			t.Helper()
			got := m.Run(t.Context(), "catalog", destination, egress.Options{}, func(ctx context.Context) error {
				if err != nil {
					egress.BodyError(ctx, err)
				}
				return err
			})
			if got != err {
				t.Fatal(got)
			}
		}
		run(context.DeadlineExceeded)
		run(nil)
		s := r.collect(t)
		s.check(t, "aimd.recovery.enabled", "", "1")
		s.check(t, "aimd.recovery.active", "", "1")
		s.check(t, "aimd.recovery.accelerating", "", "1")
		s.check(t, "aimd.recovery.accelerated_increases", "_total", "1")
		run(context.DeadlineExceeded)
		s = r.collect(t)
		s.check(t, "aimd.recovery.cooling_down", "", "1")
		s.check(t, "aimd.recovery.accelerating", "", "0")
		time.Sleep(time.Second)
		// From 2 to 5 via accelerated increase, then 3 ordinary increases.
		for range 9 {
			run(nil)
		}
		s = r.collect(t)
		s.check(t, "aimd.recovery.cooling_down", "", "0")
		s.check(t, "aimd.recovery.active", "", "0")
		s.check(t, "aimd.recovery.accelerated_increases", "_total", "4")
		for _, name := range []string{"started", "completed", "cooldowns"} {
			s.check(t, "aimd.recovery."+name, "_total", "1")
		}
	})
}

// Every expected outcome occurs once. Check the actual bucket counts so a
// second reader or repeat scrape cannot double-count a blocked attempt.
func (s snapshot) checkWaits(t *testing.T, want map[string]float64) {
	t.Helper()
	m := s.metrics["svcframe.egress.queue.wait_duration"]
	h, ok := m.Data.(metricdata.Histogram[float64])
	if !ok || m.Unit != "s" || h.Temporality != metricdata.CumulativeTemporality || len(h.DataPoints) != len(want) {
		t.Fatalf("unexpected wait histogram: %+v", m)
	}
	for outcome, seconds := range want {
		attrs := attribute.NewSet(attribute.String("outcome", outcome))
		found := false
		for _, p := range h.DataPoints {
			if !p.Attributes.Equals(&attrs) {
				continue
			}
			if p.Count != 1 || p.Sum != seconds || len(p.Bounds) < 2 {
				t.Fatal(p)
			}
			for j, b := range p.Bounds {
				if seconds <= b {
					if p.BucketCounts[j] != 1 {
						t.Fatal(p)
					}
					found = true
					break
				}
			}
		}
		if !found {
			t.Fatal(outcome)
		}
		const prefix = "svcframe_egress_queue_wait_duration_seconds_"
		label := fmt.Sprintf("outcome=%q", outcome)
		sample(t, s.prom, prefix+"count", "1", label)
		sample(t, s.prom, prefix+"sum", fmt.Sprint(seconds), label)
		sample(t, s.prom, prefix+"bucket", "1", label, `le="+Inf"`)
	}
}

func TestObserveQueueWaitLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := manager(t)
		v := m.View()
		v.Config.Parallel = 1
		if err := m.Apply(v.Revision, v.Config); err != nil {
			t.Fatal(err)
		}
		r := observe(t, m)
		slots := make(chan struct{}, 1)
		slots <- struct{}{}
		run := func(ctx context.Context) error {
			return m.Run(ctx, "catalog", destination, egress.Options{Slots: slots}, func(context.Context) error {
				time.Sleep(300 * time.Millisecond)
				return nil
			})
		}
		held := make(chan error, 1)
		go func() {
			held <- m.Run(t.Context(), "catalog", destination, egress.Options{}, func(context.Context) error {
				time.Sleep(10 * time.Millisecond)
				return nil
			})
		}()
		synctest.Wait()
		time.AfterFunc(35*time.Millisecond, func() { <-slots })
		if err := run(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := <-held; err != nil {
			t.Fatal(err)
		}
		if err := run(t.Context()); err != nil {
			t.Fatal(err)
		} // immediate, no observation
		slots <- struct{}{}
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(15*time.Millisecond, cancel)
		if err := run(ctx); err != context.Canceled {
			t.Fatal(err)
		}
		deadline := func() {
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
			defer cancel()
			if err := run(ctx); err != context.DeadlineExceeded {
				t.Fatal(err)
			}
		}
		deadline()
		want := map[string]float64{"acquired": .035, "canceled": .015, "timeout": .025}
		for range 2 {
			r.collect(t).checkWaits(t, want)
		}
		if err := r.reg.Unregister(); err != nil {
			t.Fatal(err)
		}
		deadline()
		s := r.collect(t)
		s.checkWaits(t, want)
		if _, ok := s.metrics["svcframe.egress.service_breaker.enabled"]; ok {
			t.Fatal("callback still registered")
		}
	})
}
