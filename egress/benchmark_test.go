// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"testing"
	"time"
)

// Measure policy selection and accounting for one host without network I/O.
func BenchmarkManagerRun(b *testing.B) {
	m := fixture(b)
	benchmarkRun(b, m)
}

func BenchmarkManagerRunAIMD(b *testing.B) {
	m := fixture(b)
	setAIMD(b, m, AIMDConfig{Enabled: true, TargetLatencyMS: 500})
	benchmarkRun(b, m)
}

// Repeat an outage and a full recovery without I/O or wall-clock sleeps.
func BenchmarkAIMDRecovery(b *testing.B) {
	s := managerState{parallel: 16, aimd: AIMDConfig{Enabled: true, MinLimit: 1, DecreasePercent: 50, SuccessThreshold: 10},
		recovery: AIMDRecoveryConfig{Enabled: true, SuccessThreshold: 2, CooldownMS: 1000}}
	d := destination{limit: 16}
	now := time.Now()
	b.ReportAllocs()
	for b.Loop() {
		for range 4 {
			s.observe(lease{dest: &d, limitEpoch: d.epoch}, "http_503", 0, now)
		}
		// 7 fast increments and 8 ordinary increments.
		for range 94 {
			s.observe(lease{dest: &d, limitEpoch: d.epoch}, "", 0, now)
		}
		if d.limit != 16 {
			b.Fatal(d.limit)
		}
	}
}

func BenchmarkManagerRunRelativeBudgets(b *testing.B) {
	m := fixture(b)
	setBudgets(b, m, RelativeBudgets{Retry: &RelativeBudget{Percent: 10}, Hedge: &RelativeBudget{Percent: 5}})
	benchmarkRun(b, m)
}

func BenchmarkManagerRunAdmission(b *testing.B) {
	m := fixture(b)
	setAdmission(b, m, AdmissionConfig{MaxQueued: 1024, MaxQueuedPerHost: 512, IdleTTLSeconds: 300})
	benchmarkRun(b, m)
}

// Measure the cost of opting into hedging when the primary returns quickly.
func BenchmarkRunHedgedFastPrimary(b *testing.B) {
	m := hedgeManager(b)
	opt := Options{ReplaySafe: true}
	fn := func(context.Context) (int, error) { return 1, nil }
	b.ReportAllocs()
	for b.Loop() {
		if _, err := RunHedged(b.Context(), m, "peer", example, opt, time.Second, fn); err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkRun(b *testing.B, m *Manager) {
	run := func() error {
		return m.Run(b.Context(), "quotes", example, Options{}, func(context.Context) error { return nil })
	}
	b.Run("serial", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := run(); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("parallel", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if err := run(); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})
}

// Measure accounting without network I/O for the disabled, healthy,
// windowed and fast-rejection paths.
func BenchmarkServiceBreaker(b *testing.B) {
	for _, name := range []string{"disabled", "closed", "window", "open"} {
		b.Run(name, func(b *testing.B) {
			m := fixture(b)
			c := ServiceBreakerConfig{Enabled: name != "disabled", FailureThreshold: 1, CooldownMS: 86400000}
			if name == "window" {
				c.Window = FailureWindow{Size: 100, MinSamples: 20, FailurePercent: 50}
			}
			setService(b, m, c)
			var want error
			if name == "open" {
				serviceCall(b, m, 500)
				want = ErrServiceOpen
			}
			response := serviceResponse(200)
			b.ReportAllocs()
			for b.Loop() {
				if err := m.Run(b.Context(), "quotes", example, Options{}, response); err != want {
					b.Fatal(err)
				}
			}
		})
	}
}
