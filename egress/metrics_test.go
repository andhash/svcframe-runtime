// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

func TestMetricsFixedBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		edit(t, m, func(c *Config) { c.RetryPerMinute = 1 })
		rev, _ := m.Admission()
		if got := m.Metrics(); got.RetryBudget != (BudgetMetrics{Capacity: 1, Available: 1}) || got.RetryBudget != got.HedgeBudget || !m.state.budget.last.IsZero() {
			t.Fatal(got)
		}
		err := m.Run(t.Context(), "peer", example, Options{ReplaySafe: true}, func(ctx context.Context) error {
			Retry(ctx)
			return syscall.EAGAIN
		})
		if err != syscall.EAGAIN {
			t.Fatal(err)
		}
		d := m.state.hosts["example.test:443"]
		global, local := m.state.budget, d.budget
		// Read a projected refill, even when no traffic arrives. The projection
		// must not advance either bucket or count a denial.
		time.Sleep(global.last.Add(30 * time.Second).Sub(time.Now()))
		first := m.Metrics()
		if first.RetryBudget != (BudgetMetrics{Capacity: 1, Available: .5, ExhaustedDestinations: 1, Spent: 1, Denied: 1}) ||
			first.HedgeBudget != (BudgetMetrics{Capacity: 1, Available: .5, ExhaustedDestinations: 1}) ||
			m.Metrics() != first || m.state.budget != global || d.budget != local || m.View().Revision != rev {
			t.Fatal(first)
		}
		time.Sleep(30 * time.Second)
		if got := m.Metrics(); got.RetryBudget.Available != 1 || got.HedgeBudget.ExhaustedDestinations != 0 {
			t.Fatal(got)
		}
	})
}

func TestMetricsRelativeAndExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		setAdmission(t, m, AdmissionConfig{IdleTTLSeconds: 1, MaxQueued: 1})
		setBudgets(t, m, RelativeBudgets{Retry: &RelativeBudget{Percent: 25, Burst: 2}, Hedge: &RelativeBudget{Percent: 50, Burst: 3}})
		for range 2 {
			var calls atomic.Int32
			_, err := RunHedged(t.Context(), m, "peer", example, Options{ReplaySafe: true}, time.Millisecond, func(ctx context.Context) (int, error) {
				if calls.Add(1) == 1 {
					time.Sleep(3 * time.Millisecond)
				}
				return 1, nil
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		complete(t, m, "peer", "https://other.test", nil)
		v := m.Metrics()
		if v.Hedges != (HedgeStats{Started: 1, Won: 1}) || v.Load.Destinations != 2 || v.Closed != 2 ||
			v.RetryBudget != (BudgetMetrics{Relative: true, Percent: 25, Capacity: 2, Available: .75, ExhaustedDestinations: 2}) ||
			v.HedgeBudget != (BudgetMetrics{Relative: true, Percent: 50, Capacity: 3, Available: .5, ExhaustedDestinations: 2, Spent: 1, Denied: 1}) ||
			v.RetryBudget.Denied+v.HedgeBudget.Denied != m.View().Suppressed {
			t.Fatal(v)
		}
		time.Sleep(time.Second)
		v = m.Metrics()
		if v.Load.Evicted != 2 || v.Load.Destinations != 0 || v.Closed != 0 || v.RetryBudget.ExhaustedDestinations != 0 ||
			v.HedgeBudget.Denied != 1 || v.HedgeBudget.Spent != 1 || v.RetryBudget.Available != .75 {
			t.Fatal(v)
		}
		setBudgets(t, m, RelativeBudgets{})
		if got := m.Metrics(); got.HedgeBudget.Relative || got.HedgeBudget.Denied != 1 || got.HedgeBudget.Available != 60 {
			t.Fatal(got)
		}
	})
}

func TestMetricsAIMDAndBreaker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		setAIMD(t, m, AIMDConfig{Enabled: true, MinLimit: 4, SuccessThreshold: 1})
		complete(t, m, "peer", example, context.DeadlineExceeded)
		complete(t, m, "peer", example, context.DeadlineExceeded)
		complete(t, m, "peer", example, nil)
		complete(t, m, "peer", "https://other.test", nil)
		v := m.Metrics()
		if !v.AIMDEnabled || v.MinLimit != 5 || v.MaxLimit != 8 || v.TotalLimit != 13 || v.LimitedDestinations != 1 || v.Decreases != 1 || v.Increases != 1 {
			t.Fatal(v)
		}
		setAIMD(t, m, AIMDConfig{})
		complete(t, m, "quotes", example, syscall.ECONNRESET)
		v = m.Metrics()
		if v.AIMDEnabled || v.MinLimit != 0 || v.Decreases != 1 || v.Open != 1 || v.Closed != 2 {
			t.Fatal(v)
		}
		time.Sleep(time.Second)
		if err := m.Run(t.Context(), "quotes", example, Options{}, func(context.Context) error {
			if got := m.Metrics(); got.HalfOpen != 1 || got.Open != 0 || got.InFlight != 1 {
				t.Fatal(got)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
}
