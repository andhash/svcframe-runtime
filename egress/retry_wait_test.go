// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

func TestRetryWaitSkipsExhaustedBudget(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		percent, rate, spent int
		host                 string
	}{
		{"disabled", 0, 0, 0, example},
		{"fractional", 10, 0, 0, example},
		{"fixed manager", -1, 1, 1, "https://other.test"},
		{"fixed destination", -1, 60, 10, example},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := hedgeManager(t)
				if tc.percent >= 0 {
					setBudgets(t, m, RelativeBudgets{Retry: &RelativeBudget{Percent: tc.percent}})
				} else {
					edit(t, m, func(c *Config) { c.RetryPerMinute = tc.rate })
					g := m.current.Load()
					d := g.target("example.test:443")
					for range tc.spent {
						if g.prepareRetry(d) != prepaidRetry {
							t.Fatal("failed to exhaust budget")
						}
					}
					// The next token would arrive during even the shortest
					// backoff. An empty bucket must still fail immediately.
					time.Sleep(time.Minute/time.Duration(min(tc.rate, 10)) - time.Millisecond)
				}
				start := time.Now()
				calls := 0
				err := m.Run(t.Context(), "peer", tc.host, Options{ReplaySafe: true}, func(ctx context.Context) error {
					calls++
					Retry(ctx)
					return syscall.EAGAIN
				})
				v := m.View()
				if elapsed := time.Since(start); elapsed != 0 || err != syscall.EAGAIN || calls != 1 ||
					v.Suppressed != 1 || len(v.Routes) != 1 || v.Routes[0].Retries != 0 {
					t.Fatalf("elapsed=%s err=%v calls=%d suppressed=%d routes=%+v", elapsed, err, calls, v.Suppressed, v.Routes)
				}
			})
		})
	}
}

func TestRetryWaitSkipsRetryAfter(t *testing.T) {
	var received atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		received.Add(1)
		w.Header().Set("Retry-After", "4")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()
	m := hedgeManager(t)
	setBudgets(t, m, RelativeBudgets{Retry: &RelativeBudget{Percent: 10}})
	throttled := errors.New("throttled")
	parent, cancel := context.WithCancel(t.Context())
	defer cancel()
	// Cancel well before Retry-After, but only after receiving the response.
	// A suppressed retry must return the original error before cancellation.
	var timer *time.Timer
	err := m.Run(parent, "peer", srv.URL, Options{ReplaySafe: true}, func(ctx context.Context) error {
		if err := getFrom(srv)(ctx); err != nil {
			return err
		}
		timer = time.AfterFunc(time.Second, cancel)
		return throttled
	})
	if timer != nil {
		timer.Stop()
	}
	v := m.View()
	if err != throttled || received.Load() != 1 || v.Suppressed != 1 ||
		len(v.Routes) != 1 || v.Routes[0].LastError != "http_429" {
		t.Fatalf("err=%v requests=%d suppressed=%d routes=%+v", err, received.Load(), v.Suppressed, v.Routes)
	}
}

func TestRetryWaitRechecksBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		edit(t, m, func(c *Config) { c.RetryPerMinute = 1 })
		g := m.current.Load()
		d := g.target("example.test:443")
		// Another operation can still spend the token during backoff.
		time.AfterFunc(10*time.Millisecond, func() {
			g.mu.Lock()
			defer g.mu.Unlock()
			if g.prepareRetry(d) != prepaidRetry {
				t.Error("retry reserved the token before waiting")
			}
		})
		start := time.Now()
		calls := 0
		err := m.Run(t.Context(), "peer", example, Options{ReplaySafe: true}, func(ctx context.Context) error {
			calls++
			Retry(ctx)
			return syscall.EAGAIN
		})
		if elapsed := time.Since(start); elapsed < 50*time.Millisecond || elapsed > 150*time.Millisecond ||
			err != syscall.EAGAIN || calls != 1 || m.View().Suppressed != 1 {
			t.Fatal(elapsed, err, calls, m.View().Suppressed)
		}
	})
}

func TestRetryWaitWithCredit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		setBudgets(t, m, RelativeBudgets{Retry: &RelativeBudget{Percent: 100}})
		// Simulate the parsed Retry-After delay to use virtual time. The
		// first retry spends the only credit. Skip the next delay.
		start := time.Now()
		calls := 0
		_, err := RunHedged(t.Context(), m, "peer", example, Options{ReplaySafe: true}, time.Second, func(ctx context.Context) (int, error) {
			calls++
			ctx.Value(attemptKey{}).(*attempt).result = outcome{reason: "http_503", retry: true, delay: 2 * time.Second}
			return 0, syscall.EAGAIN
		})
		if elapsed := time.Since(start); elapsed != 2*time.Second || err != syscall.EAGAIN ||
			calls != 2 || m.View().Suppressed != 1 || m.HedgeStats().Started != 0 {
			t.Fatal(elapsed, err, calls, m.View().Suppressed, m.HedgeStats())
		}
	})
}
