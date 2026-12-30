// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

func hedgeManager(t testing.TB) *Manager {
	t.Helper()
	m := fixture(t)
	v := m.View()
	v.Config.Policies["peer"] = Policy{Mode: "system", Attempts: 3}
	if err := m.Apply(v.Revision, v.Config); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestHedgeOptIn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		edit(t, m, addPolicy)
		start := time.Now()
		var calls atomic.Int32
		slow := func(ctx context.Context) (int, error) {
			calls.Add(1)
			time.Sleep(time.Second)
			return 7, nil
		}
		// Keep v0.3.0 unkeyed literals compiling. Run remains sequential.
		safe := Options{true, nil}
		if err := m.Run(t.Context(), "peer", example, safe, func(ctx context.Context) error { _, err := slow(ctx); return err }); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			name string
			opt  Options
		}{
			{"peer", Options{}}, {"other", safe},
		} {
			if n, err := RunHedged(t.Context(), m, tc.name, example, tc.opt, time.Millisecond, slow); err != nil || n != 7 {
				t.Fatal(n, err)
			}
		}
		if n, err := RunHedged(t.Context(), m, "peer", example, safe, 2*time.Second, slow); err != nil || n != 7 {
			t.Fatal(n, err)
		}
		for _, delay := range []time.Duration{0, -1} {
			if _, err := RunHedged(t.Context(), m, "peer", example, safe, delay, slow); err == nil {
				t.Fatal("invalid delay accepted")
			}
		}
		if _, err := RunHedged(t.Context(), m, "missing", example, safe, time.Second, slow); err != ErrPolicy {
			t.Fatal(err)
		}
		if calls.Load() != 4 || time.Since(start) != 4*time.Second || m.View().Routes[0].Retries != 0 {
			t.Fatal(calls.Load(), time.Since(start))
		}
	})
}

func TestHedgeFailoverWinner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		setAIMD(t, m, AIMDConfig{Enabled: true, TargetLatencyMS: 10})
		slots := make(chan struct{}, 2)
		started := time.Now()
		var canceled atomic.Bool
		got, err := RunHedged(t.Context(), m, "quotes", example, Options{ReplaySafe: true, Slots: slots}, 50*time.Millisecond, func(ctx context.Context) (string, error) {
			addr := ctx.Value(attemptKey{}).(*attempt).addr
			if addr == "127.0.0.1" {
				<-ctx.Done()
				canceled.Store(errors.Is(ctx.Err(), context.Canceled))
				// Even a late link failure must leave the primary healthy.
				BodyError(ctx, syscall.ECONNRESET)
				return "late", syscall.ECONNRESET
			}
			if len(slots) != 2 {
				return "", errors.New("missing slot reservation")
			}
			return addr, nil
		})
		if err != nil || got != "::1" || !canceled.Load() || len(slots) != 0 || time.Since(started) != 50*time.Millisecond {
			t.Fatal(got, err, canceled.Load(), len(slots), time.Since(started))
		}
		v := m.View()
		if len(v.Routes) != 2 || v.Routes[0].Attempts != 0 || v.Routes[0].State != "closed" || v.Routes[1].Retries != 1 || v.Routes[1].Success != 1 || len(v.Active) != 1 || v.Active[0].Address != "::1" {
			t.Fatal(v)
		}
		checkLimit(t, m, 8, 0, 0)
	})
}

func TestHedgePrimaryWins(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, fail := range []bool{false, true} {
			m := hedgeManager(t)
			var calls atomic.Int32
			got, err := RunHedged(t.Context(), m, "peer", example, Options{ReplaySafe: true}, time.Second, func(ctx context.Context) (string, error) {
				if calls.Add(1) == 1 {
					time.Sleep(2 * time.Second)
					return "primary", nil
				}
				if fail {
					return "bad", errors.New("unavailable")
				}
				<-ctx.Done()
				return "late", nil
			})
			if err != nil || got != "primary" || calls.Load() != 2 {
				t.Fatal(got, err, calls.Load())
			}
			if stats := m.HedgeStats(); stats != (HedgeStats{Started: 1}) {
				t.Fatal(stats)
			}
			route := m.View().Routes[0]
			if route.Success != 1 || (route.Retries == 1) != fail || route.Attempts != 1+route.Retries {
				t.Fatal(route)
			}
		}
	})
}

func TestHedgeBothFail(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, primaryFirst := range []bool{true, false} {
			m := hedgeManager(t)
			var calls atomic.Int32
			primary, backup := errors.New("primary"), errors.New("backup")
			got, err := RunHedged(t.Context(), m, "peer", example, Options{ReplaySafe: true}, time.Second, func(ctx context.Context) (int, error) {
				Retry(ctx)
				if calls.Add(1) == 1 {
					time.Sleep(2 * time.Second)
					return 11, primary
				}
				if primaryFirst {
					time.Sleep(2 * time.Second)
				}
				return 22, backup
			})
			if got != 0 || !errors.Is(err, primary) || !errors.Is(err, backup) || calls.Load() != 2 {
				t.Fatal(got, err, calls.Load())
			}
			if r := m.View().Routes[0]; r.Attempts != 2 || r.Retries != 1 || r.State != "closed" {
				t.Fatal(r)
			}
		}
	})
}

func TestHedgeFirstErrorKeepsBackupRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		var calls atomic.Int32
		got, err := RunHedged(t.Context(), m, "peer", example, Options{ReplaySafe: true}, time.Second, func(ctx context.Context) (string, error) {
			if calls.Add(1) == 1 {
				time.Sleep(2 * time.Second)
				return "", errors.New("primary failed")
			}
			time.Sleep(2 * time.Second)
			return "ok", ctx.Err()
		})
		if got != "ok" || err != nil || m.HedgeStats().Won != 1 {
			t.Fatal(got, err, m.HedgeStats())
		}
	})
}

func TestHedgeCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		setAIMD(t, m, AIMDConfig{Enabled: true})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var calls atomic.Int32
		_, err := RunHedged(ctx, m, "peer", example, Options{ReplaySafe: true}, time.Millisecond, func(ctx context.Context) (int, error) {
			if calls.Add(1) == 2 {
				cancel()
			}
			<-ctx.Done()
			BodyError(ctx, syscall.ECONNRESET)
			return 0, syscall.ECONNRESET
		})
		if err != context.Canceled || calls.Load() != 2 || m.View().Routes[0].Attempts != 0 || m.HedgeStats().Won != 0 {
			t.Fatal(err, calls.Load(), m.HedgeStats())
		}
		checkLimit(t, m, 8, 0, 0)
	})
}

func TestHedgeEarlyFailureUsesSerialRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		start := time.Now()
		got, err := RunHedged(t.Context(), m, "quotes", example, Options{ReplaySafe: true}, time.Second, func(ctx context.Context) (string, error) {
			addr := ctx.Value(attemptKey{}).(*attempt).addr
			if addr == "127.0.0.1" {
				BodyError(ctx, syscall.ECONNRESET)
				return "", syscall.ECONNRESET
			}
			return addr, nil
		})
		if got != "::1" || err != nil || time.Since(start) != 0 {
			t.Fatal(got, err, time.Since(start))
		}
		if v := m.View(); v.Routes[0].State != "open" || v.Routes[1].Retries != 1 {
			t.Fatal(v)
		}
	})
}

func TestHedgeDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, limit := range []time.Duration{10 * time.Millisecond, 100 * time.Millisecond, time.Second} {
			m := hedgeManager(t)
			edit(t, m, func(c *Config) { c.Policies["peer"] = Policy{Mode: "system", Deadline: 200, Attempts: 2} })
			setAIMD(t, m, AIMDConfig{Enabled: true})
			ctx, cancel := context.WithTimeout(t.Context(), limit)
			start := time.Now()
			var calls atomic.Int32
			_, err := RunHedged(ctx, m, "peer", example, Options{ReplaySafe: true}, 50*time.Millisecond, func(ctx context.Context) (int, error) {
				calls.Add(1)
				<-ctx.Done()
				return 1, ctx.Err()
			})
			cancel()
			want := int32(2)
			if limit < 50*time.Millisecond {
				want = 1
			}
			if err != context.DeadlineExceeded || calls.Load() != want || time.Since(start) != min(limit, 200*time.Millisecond) {
				t.Fatal(err, calls.Load(), time.Since(start))
			}
			checkLimit(t, m, 8, 0, 0)
			if m.View().Routes[0].Attempts != 0 {
				t.Fatal("cancellation affected route health")
			}
		}
	})
}

func TestHedgeCapacityAndBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		edit(t, m, func(c *Config) { c.RetryPerMinute = 1; c.Parallel = 2 })
		setAIMD(t, m, AIMDConfig{Enabled: true, SuccessThreshold: 1})
		complete(t, m, "peer", example, context.DeadlineExceeded)
		checkLimit(t, m, 1, 0, 0)
		run := func(url string, capacity int, want int32) {
			t.Helper()
			var calls atomic.Int32
			slots := make(chan struct{}, capacity)
			_, err := RunHedged(t.Context(), m, "peer", url, Options{ReplaySafe: true, Slots: slots}, time.Millisecond, func(ctx context.Context) (int, error) {
				if calls.Add(1) == 1 {
					time.Sleep(2 * time.Millisecond)
				}
				return 1, nil
			})
			if calls.Load() != want || len(slots) != 0 || err != nil {
				t.Fatal(calls.Load(), len(slots), err)
			}
		}
		run(example, 2, 1) // AIMD floor, then the success raises it to two
		checkLimit(t, m, 2, 0, 0)
		run(example, 1, 1) // application slot occupied
		run(example, 2, 2) // one available retry token
		edit(t, m, addPolicy)
		if stats := m.HedgeStats(); stats != (HedgeStats{Started: 1, Won: 1}) {
			t.Fatal(stats)
		}
		run("https://other.test", 2, 1)
		if v := m.View(); v.Suppressed != 1 {
			t.Fatal(v.Suppressed)
		}
		time.Sleep(time.Minute)
		run(example, 2, 2)
		if stats := m.HedgeStats(); stats != (HedgeStats{Started: 2, Won: 2}) {
			t.Fatal(stats)
		}
	})
}

func TestHedgePanics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, who := range []int32{1, 2} {
			m := hedgeManager(t)
			setAIMD(t, m, AIMDConfig{Enabled: true})
			slots := make(chan struct{}, 2)
			var calls atomic.Int32
			func() {
				defer func() {
					if got := recover(); got != "boom" {
						t.Fatalf("panic = %v", got)
					}
				}()
				_, _ = RunHedged(t.Context(), m, "peer", example, Options{ReplaySafe: true, Slots: slots}, time.Millisecond, func(ctx context.Context) (int, error) {
					if calls.Add(1) == who {
						panic("boom")
					}
					<-ctx.Done()
					return 0, ctx.Err()
				})
			}()
			if len(slots) != 0 || calls.Load() != who || m.View().Routes[0].Attempts != 0 {
				t.Fatal("panic leaked a slot or changed route health")
			}
			checkLimit(t, m, 8, 0, 0)
		}
	})
}

func TestHedgeHTTP(t *testing.T) {
	var received atomic.Int32
	canceled := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if received.Add(1) == 1 {
			<-r.Context().Done()
			close(canceled)
			return
		}
		fmt.Fprint(w, "fresh")
	}))
	defer srv.Close()
	m := hedgeManager(t)
	setAIMD(t, m, AIMDConfig{Enabled: true})
	got, err := RunHedged(t.Context(), m, "peer", srv.URL, Options{ReplaySafe: true}, 50*time.Millisecond, func(ctx context.Context) (string, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
		if err != nil {
			return "", err
		}
		resp, err := Do(srv.Client(), req)
		if err != nil {
			return "", err
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			BodyError(ctx, err)
		}
		return string(b), err
	})
	if got != "fresh" || err != nil || received.Load() != 2 {
		t.Fatal(got, err, received.Load())
	}
	if stats := m.HedgeStats(); stats.Started != 1 {
		t.Fatal(stats)
	}
	select {
	case <-canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("server did not see cancellation")
	}
	checkLimit(t, m, 8, 0, 0)
	if r := m.View().Routes[0]; r.Attempts != 1 || r.Success != 1 || r.State != "closed" {
		t.Fatal(r)
	}
}

func TestHedgeAdmissionAndReload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		edit(t, m, func(c *Config) { c.Parallel = 2 })
		slots := make(chan struct{}, 2)
		slots <- struct{}{}
		slots <- struct{}{}
		go func() {
			time.Sleep(time.Second)
			<-slots
			<-slots
		}()
		var calls atomic.Int32
		start := time.Now()
		got, err := RunHedged(t.Context(), m, "peer", example, Options{ReplaySafe: true, Slots: slots}, 50*time.Millisecond, func(ctx context.Context) (int, error) {
			if calls.Add(1) == 1 {
				<-ctx.Done()
				return 0, ctx.Err()
			}
			return 42, nil
		})
		if err != nil || got != 42 || time.Since(start) != 1050*time.Millisecond || len(slots) != 0 {
			t.Fatal(got, err, time.Since(start))
		}
		// A live limit change applies even to a timer from a retired generation.
		calls.Store(0)
		_, err = RunHedged(t.Context(), m, "peer", example, Options{ReplaySafe: true}, time.Second, func(ctx context.Context) (int, error) {
			calls.Add(1)
			v := m.View()
			v.Config.Parallel = 1
			if err := m.Apply(v.Revision, v.Config); err != nil {
				return 0, err
			}
			time.Sleep(2 * time.Second)
			return 1, nil
		})
		if err != nil || calls.Load() != 1 {
			t.Fatal(err, calls.Load())
		}
	})
}

func TestHedgeCircuitRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		edit(t, m, func(c *Config) {
			c.Policies["backup"] = Policy{Mode: "fixed", Addresses: []string{"b"}, Breaker: Breaker{1, 1, 1, 2}}
		})
		var calls atomic.Int32
		run := func() {
			t.Helper()
			calls.Store(0)
			_, err := RunHedged(t.Context(), m, "quotes", example, Options{ReplaySafe: true}, 10*time.Millisecond, func(context.Context) (int, error) {
				calls.Add(1)
				time.Sleep(30 * time.Millisecond)
				return 1, nil
			})
			if err != nil || calls.Load() != 1 {
				t.Fatal(err, calls.Load())
			}
		}
		complete(t, m, "backup", example, syscall.ECONNRESET)
		run() // alternate circuit is open
		time.Sleep(time.Second)
		run() // a delayed copy must not consume the sole recovery probe
		if m.View().Routes[1].State != "open" {
			t.Fatal("hedge probed the backup")
		}
		complete(t, m, "backup", example, nil)
		complete(t, m, "quotes", example, syscall.ECONNRESET)
		time.Sleep(time.Second)
		run() // the primary is itself a recovery probe
		if v := m.View(); v.Routes[0].State != "closed" || v.Routes[1].Attempts != 2 {
			t.Fatal(v.Routes)
		}
	})
}

func TestHedgeDestinationBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		var calls atomic.Int32
		for i := range 12 {
			url := example
			if i == 11 {
				url = "https://another.test"
			}
			calls.Store(0)
			_, err := RunHedged(t.Context(), m, "peer", url, Options{ReplaySafe: true}, time.Millisecond, func(ctx context.Context) (int, error) {
				if calls.Add(1) == 1 {
					time.Sleep(2 * time.Millisecond)
				}
				return 0, nil
			})
			want := int32(2)
			if i == 10 {
				want = 1
			}
			if err != nil || calls.Load() != want {
				t.Fatal(i, err, calls.Load())
			}
		}
		if m.View().Suppressed != 1 {
			t.Fatal("expected one local suppression")
		}
	})
}

func TestHedgeAfterHeaders(t *testing.T) {
	var received atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		received.Add(1)
		w.Header().Set("Retry-After", "30")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()
	m := hedgeManager(t)
	setAIMD(t, m, AIMDConfig{Enabled: true})
	throttled := errors.New("throttled")
	_, err := RunHedged(t.Context(), m, "peer", srv.URL, Options{ReplaySafe: true}, 100*time.Millisecond, func(ctx context.Context) (int, error) {
		if err := getFrom(srv)(ctx); err != nil {
			return 0, err
		}
		// Spend longer than the hedge delay processing an already known response.
		time.Sleep(125 * time.Millisecond)
		return 0, throttled
	})
	if err != throttled || received.Load() != 1 {
		t.Fatal(err, received.Load())
	}
	checkLimit(t, m, 4, 0, 0)
}
