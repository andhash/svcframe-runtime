// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

func TestMetricsServiceProbeLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		setAdmission(t, m, AdmissionConfig{IdleTTLSeconds: 10})
		setService(t, m, ServiceBreakerConfig{Enabled: true, FailureThreshold: 1, RecoveryThreshold: 2})
		serviceCall(t, m, 503)
		if err := m.Run(t.Context(), "quotes", example, Options{}, serviceResponse(200)); err != ErrServiceOpen {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		_, err := RunHedged(t.Context(), m, "quotes", example, Options{ReplaySafe: true}, time.Millisecond, func(ctx context.Context) (int, error) {
			v := m.MetricsWithRecovery()
			if v.ServiceBreaker.HalfOpen != 1 || v.ServiceBreaker.Probes != (ProbeMetrics{Started: 1, InFlight: 1}) || v.RouteProbes != (ProbeMetrics{}) {
				t.Fatal(v)
			}
			return 0, serviceResponse(404)(ctx)
		})
		if err != nil {
			t.Fatal(err)
		}
		complete(t, m, "quotes", example, context.Canceled)
		serviceCall(t, m, 500)
		time.Sleep(2 * time.Second)
		serviceCall(t, m, 200)
		if v := m.MetricsWithRecovery().ServiceBreaker; v.HalfOpen != 1 || v.Recoveries != 0 || v.Probes.Succeeded != 1 {
			t.Fatal(v)
		}
		serviceCall(t, m, 204)
		want := ServiceBreakerMetrics{Enabled: true, Closed: 1, Failures: 2, Openings: 2, Rejected: 1, Recoveries: 1,
			Probes: ProbeMetrics{Started: 5, Succeeded: 2, Failed: 1, Neutral: 1, Canceled: 1}}
		if v := m.MetricsWithRecovery(); v.ServiceBreaker != want || v.Metrics != m.Metrics() {
			t.Fatal(v)
		}
		time.Sleep(10 * time.Second)
		want.Closed = 0
		if v := m.MetricsWithRecovery(); v.Load.Evicted != 1 || v.ServiceBreaker != want {
			t.Fatal(v)
		}

		serviceCall(t, m, 500)
		time.Sleep(time.Second)
		err = m.Run(t.Context(), "quotes", example, Options{}, func(ctx context.Context) error {
			setService(t, m, ServiceBreakerConfig{})
			if v := m.MetricsWithRecovery().ServiceBreaker; v.Enabled || v.Probes.InFlight != 1 {
				t.Fatal(v)
			}
			return serviceResponse(200)(ctx)
		})
		want.Enabled = false
		want.Openings++
		want.Failures++
		want.Probes.Started++
		want.Probes.Discarded++
		if v := m.MetricsWithRecovery().ServiceBreaker; err != nil || v != want {
			t.Fatal(err, v)
		}
	})
}

func TestMetricsRouteProbes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		complete(t, m, "quotes", example, syscall.ECONNRESET)
		time.Sleep(time.Second)
		complete(t, m, "quotes", example, syscall.ECONNRESET)
		time.Sleep(2 * time.Second)
		complete(t, m, "quotes", example, context.Canceled)
		serviceCall(t, m, 404)
		time.Sleep(time.Second)
		complete(t, m, "quotes", example, nil)
		v := m.MetricsWithRecovery()
		if v.RouteProbes != (ProbeMetrics{Started: 4, Failed: 1, Canceled: 1, Neutral: 1, Succeeded: 1}) || v.ServiceBreaker != (ServiceBreakerMetrics{}) || v.Closed != 1 {
			t.Fatal(v)
		}
	})
}

func TestMetricsAIMDRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		setRecovery(t, m, AIMDRecoveryConfig{Enabled: true, SuccessThreshold: 1})
		if v := m.MetricsWithRecovery().AIMDRecovery; v.Enabled {
			t.Fatal(v)
		}
		setAIMD(t, m, AIMDConfig{Enabled: true, SuccessThreshold: 3})
		check := func(want AIMDRecoveryMetrics) {
			t.Helper()
			for range 2 {
				if got := m.MetricsWithRecovery().AIMDRecovery; got != want {
					t.Fatalf("got %+v, want %+v", got, want)
				}
			}
		}
		serviceCall(t, m, 503) // 8 -> 4
		want := AIMDRecoveryMetrics{Enabled: true, Started: 1, Active: 1, Accelerating: 1}
		check(want)
		serviceCall(t, m, 200) // 4 -> 5
		want.AcceleratedIncreases++
		check(want)
		serviceCall(t, m, 503) // 5 -> 2, enter cooldown
		serviceCall(t, m, 503) // 2 -> 1, extend cooldown
		want.Accelerating = 0
		want.Cooldowns = 1
		want.CoolingDown = 1
		check(want)
		time.Sleep(time.Second)
		want.CoolingDown = 0
		want.Accelerating = 1
		check(want)
		for range 3 {
			serviceCall(t, m, 200)
		} // 1 -> 4, end of fast phase
		want.AcceleratedIncreases += 3
		want.Accelerating = 0
		check(want)
		for range 12 {
			serviceCall(t, m, 200)
		} // 4 -> 8
		want.Active = 0
		want.Completed = 1
		check(want)
		setAIMD(t, m, AIMDConfig{})
		want.Enabled = false
		check(want)
	})
}
