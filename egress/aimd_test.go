// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func setAIMD(t testing.TB, m *Manager, a AIMDConfig) {
	t.Helper()
	rev, c := m.Configuration()
	c.AIMD = a
	if err := m.ApplyConfiguration(rev, c); err != nil {
		t.Fatal(err)
	}
}

func checkLimit(t *testing.T, m *Manager, limit, running, waiting int) {
	t.Helper()
	rows := m.AdaptiveLimits()
	if len(rows) != 1 || rows[0].Limit != limit || rows[0].InFlight != running || rows[0].Waiting != waiting {
		t.Fatalf("got %+v, want limit=%d running=%d waiting=%d", rows, limit, running, waiting)
	}
}

func TestAIMDCompatibility(t *testing.T) {
	m := fixture(t)
	// Keep v0.2.0 positional literals, serialized settings and revisions.
	s := Settings{m.View().Config, map[string]FailureWindow{"quotes": {4, 0, 2, 50}}}
	if err := m.ApplySettings(m.View().Revision, s); err != nil {
		t.Fatal(err)
	}
	complete(t, m, "quotes", example, context.DeadlineExceeded)
	rev, c := m.Configuration()
	original, _ := json.Marshal(s)
	got, _ := json.Marshal(c)
	if string(got) != string(original) || rev != fmt.Sprintf("%x", sha256.Sum256(original)) || m.AdaptiveLimits() != nil {
		t.Fatalf("changed v0.2.0 behavior: %s %s", got, rev)
	}
	setAIMD(t, m, AIMDConfig{Enabled: true})
	next, c := m.Configuration()
	defaults := AIMDConfig{Enabled: true, MinLimit: 1, SuccessThreshold: 10, DecreasePercent: 50}
	if next == rev || c.AIMD != defaults || m.ApplyConfiguration(rev, c) != ErrConflict {
		t.Fatal("defaults or revision", c)
	}
	checkLimit(t, m, 8, 0, 0)
	c.AIMD.Enabled = false
	if err := m.ApplyConfiguration(next, c); err != nil {
		t.Fatal(err)
	}
	if r, _ := m.Settings(); r != rev || m.AdaptiveLimits() != nil {
		t.Fatal("legacy revision was not restored")
	}
}

func TestAIMDValidation(t *testing.T) {
	m := fixture(t)
	rev, c := m.Configuration()
	for _, a := range []AIMDConfig{
		{MinLimit: -1}, {MinLimit: 9}, {SuccessThreshold: -1}, {SuccessThreshold: 10001},
		{DecreasePercent: -1}, {DecreasePercent: 100}, {TargetLatencyMS: -1}, {TargetLatencyMS: 120001},
	} {
		a.Enabled = true
		c.AIMD = a
		if err := m.ApplyConfiguration(rev, c); err == nil || errors.Is(err, ErrConflict) {
			t.Fatalf("%+v: %v", a, err)
		}
	}
	setAIMD(t, m, AIMDConfig{Enabled: true, MinLimit: 8, SuccessThreshold: 10000, DecreasePercent: 99, TargetLatencyMS: 120000})
	v := m.View()
	v.Config.Parallel = 7
	if err := m.Apply(v.Revision, v.Config); err == nil || m.View().Revision != v.Revision {
		t.Fatal("accepted ceiling below floor")
	}
}

func TestAIMDFeedback(t *testing.T) {
	m := fixture(t)
	edit(t, m, addPolicy)
	setAIMD(t, m, AIMDConfig{Enabled: true, MinLimit: 2, SuccessThreshold: 2, DecreasePercent: 25})
	rev, _ := m.Configuration()
	// Body timeouts reduce concurrency without tripping the route breaker.
	for _, want := range []int{6, 4, 3, 2, 2} {
		complete(t, m, "quotes", example, context.DeadlineExceeded)
		checkLimit(t, m, want, 0, 0)
	}
	complete(t, m, "other", "https://EXAMPLE.test:443/other", nil)
	complete(t, m, "quotes", example, context.DeadlineExceeded) // clears credit at the floor
	complete(t, m, "quotes", example, nil)
	checkLimit(t, m, 2, 0, 0)
	complete(t, m, "quotes", example, &net.DNSError{IsTimeout: true})
	complete(t, m, "other", example, nil)
	checkLimit(t, m, 3, 0, 0)
	complete(t, m, "other", "https://example.test:444/", nil)
	want := []AdaptiveLimit{{Host: "example.test:443", Limit: 3}, {Host: "example.test:444", Limit: 8}}
	if got := m.AdaptiveLimits(); !slices.Equal(got, want) {
		t.Fatalf("destination isolation: %+v", got)
	}
	for range 20 {
		complete(t, m, "other", example, nil)
	}
	if got := m.AdaptiveLimits(); got[0].Limit != 8 || m.View().Revision != rev {
		t.Fatalf("ceiling or revision: %+v", got)
	}
}

func TestAIMDHTTP(t *testing.T) {
	statuses := make(chan int, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(<-statuses) }))
	defer srv.Close()
	m := fixture(t)
	edit(t, m, func(c *Config) { c.Parallel = 16; addPolicy(c) })
	setAIMD(t, m, AIMDConfig{Enabled: true, SuccessThreshold: 1})
	for _, step := range []struct{ status, limit int }{
		{429, 8}, {401, 8}, {500, 8}, {503, 4}, {408, 2}, {504, 1}, {200, 2},
	} {
		statuses <- step.status
		// getFrom deliberately returns nil for all statuses.
		if err := m.Run(t.Context(), "other", srv.URL, Options{ReplaySafe: true}, getFrom(srv)); err != nil {
			t.Fatal(err)
		}
		checkLimit(t, m, step.limit, 0, 0)
	}
	if r := m.View().Routes[0]; r.State != "closed" || r.Retries != 0 || r.Success != 1 {
		t.Fatal(r)
	}
}

func TestAIMDFailover(t *testing.T) {
	m := fixture(t)
	setAIMD(t, m, AIMDConfig{Enabled: true, SuccessThreshold: 2})
	calls := 0
	err := m.Run(t.Context(), "quotes", example, Options{ReplaySafe: true}, func(ctx context.Context) error {
		calls++
		if calls == 1 {
			timeout := &net.OpError{Op: "dial", Err: context.DeadlineExceeded}
			BodyError(ctx, timeout)
			return timeout
		}
		checkLimit(t, m, 4, 1, 0)
		return nil
	})
	v := m.View()
	if err != nil || calls != 2 || len(v.Routes) != 2 || v.Routes[0].State != "open" || v.Routes[1].Retries != 1 {
		t.Fatalf("failover: %v, %d calls, %+v", err, calls, v.Routes)
	}
	complete(t, m, "quotes", example, nil)
	checkLimit(t, m, 5, 0, 0)
}

func TestAIMDLatency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		setAIMD(t, m, AIMDConfig{Enabled: true, SuccessThreshold: 1, TargetLatencyMS: 50})
		slow := func(ctx context.Context) error { time.Sleep(50*time.Millisecond + 1); return nil }
		if err := m.Run(t.Context(), "quotes", example, Options{}, slow); err != nil {
			t.Fatal(err)
		}
		checkLimit(t, m, 4, 0, 0)

		slots := make(chan struct{}, 1)
		slots <- struct{}{}
		go func() { time.Sleep(time.Second); <-slots }()
		err := m.Run(t.Context(), "quotes", example, Options{Slots: slots}, func(context.Context) error {
			time.Sleep(50 * time.Millisecond)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		checkLimit(t, m, 5, 0, 0)
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		if err := m.Run(ctx, "quotes", example, Options{}, slow); err != context.DeadlineExceeded {
			t.Fatal(err)
		}
		checkLimit(t, m, 5, 0, 0)
		if r := m.View().Routes[0]; r.Success != 2 || r.Attempts != 2 {
			t.Fatal(r)
		}
	})
}

func TestAIMDReload(t *testing.T) {
	m := fixture(t)
	setAIMD(t, m, AIMDConfig{Enabled: true, SuccessThreshold: 2})
	complete(t, m, "quotes", example, context.DeadlineExceeded)
	complete(t, m, "quotes", example, nil)
	edit(t, m, func(c *Config) { addPolicy(c); c.RetryPerMinute++ })
	rev, s := m.Settings()
	s.FailureWindows["other"] = FailureWindow{Size: 2, MinSamples: 2, FailurePercent: 100}
	if err := m.ApplySettings(rev, s); err != nil {
		t.Fatal(err)
	}
	complete(t, m, "other", example, nil)
	checkLimit(t, m, 5, 0, 0)
	edit(t, m, func(c *Config) { c.Parallel = 3 })
	checkLimit(t, m, 3, 0, 0)
	edit(t, m, func(c *Config) { c.Parallel = 10 })
	checkLimit(t, m, 3, 0, 0)
	// A previous controller's late timeout cannot reduce the new limit.
	err := m.Run(t.Context(), "other", example, Options{}, func(ctx context.Context) error {
		setAIMD(t, m, AIMDConfig{Enabled: true, MinLimit: 1, SuccessThreshold: 1})
		BodyError(ctx, context.DeadlineExceeded)
		return context.DeadlineExceeded
	})
	if err != context.DeadlineExceeded {
		t.Fatal(err)
	}
	checkLimit(t, m, 3, 0, 0)
	setAIMD(t, m, AIMDConfig{Enabled: true, MinLimit: 4, SuccessThreshold: 1})
	checkLimit(t, m, 4, 0, 0)
	err = m.Run(t.Context(), "other", example, Options{}, func(ctx context.Context) error {
		edit(t, m, func(c *Config) { c.RetryPerMinute++ })
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	checkLimit(t, m, 5, 0, 0)
}

func TestAIMDConcurrentReload(t *testing.T) {
	m := fixture(t)
	setAIMD(t, m, AIMDConfig{Enabled: true, SuccessThreshold: 3})
	var workers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			for i := range 40 {
				err := m.Run(t.Context(), "quotes", example, Options{}, func(ctx context.Context) error {
					if i%7 == 0 {
						BodyError(ctx, context.DeadlineExceeded)
						return context.DeadlineExceeded
					}
					return nil
				})
				if err != nil && err != context.DeadlineExceeded {
					t.Error(err)
					return
				}
				rows := m.AdaptiveLimits()
				if len(rows) != 1 || rows[0].Limit < 1 || rows[0].Limit > 8 {
					t.Error(rows)
					return
				}
			}
		})
	}
	for i := range 10 {
		edit(t, m, func(c *Config) { c.Parallel = 1 + i%8 })
	}
	workers.Wait()
	if r := m.View().Routes[0]; r.Attempts != 320 || r.Success != 272 {
		t.Fatal(r)
	}
	if row := m.AdaptiveLimits()[0]; row.InFlight != 0 || row.Waiting != 0 || row.Limit > 2 {
		t.Fatal(row)
	}
}

// One wave of concurrent overload signals reduces the limit once. The
// previous wave's successes cannot cancel the reduction. Waiters keep FIFO
// order while excess work drains, including across a canceled wait.
func TestAIMDQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		edit(t, m, func(c *Config) { c.Parallel = 4 })
		setAIMD(t, m, AIMDConfig{Enabled: true, SuccessThreshold: 1})
		started := make(chan int, 9)
		var finish [9]chan struct{}
		for i := range finish {
			finish[i] = make(chan struct{})
		}
		defer func() {
			for _, ch := range finish {
				close(ch)
			}
			synctest.Wait()
		}()
		for i, ch := range finish {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			go func() {
				err := m.Run(ctx, "quotes", example, Options{}, func(ctx context.Context) error {
					started <- i
					<-ch
					if i < 2 {
						BodyError(ctx, context.DeadlineExceeded)
						return context.DeadlineExceeded
					}
					return nil
				})
				if err != nil && err != context.Canceled && err != context.DeadlineExceeded {
					t.Error(err)
				}
			}()
			synctest.Wait()
			if i == 4 {
				cancel()
				synctest.Wait()
			}
		}
		checkLimit(t, m, 4, 4, 4)
		for i := range 4 {
			if got := <-started; got != i {
				t.Fatal(got)
			}
		}
		done := func(i int) {
			t.Helper()
			select {
			case finish[i] <- struct{}{}:
			default:
				t.Fatalf("attempt %d not active", i)
			}
			synctest.Wait()
		}
		done(0)
		checkLimit(t, m, 2, 3, 4)
		done(1)
		checkLimit(t, m, 2, 2, 4)
		done(2)
		checkLimit(t, m, 2, 2, 3)
		if got := <-started; got != 5 {
			t.Fatal("FIFO", got)
		}
		done(5)
		checkLimit(t, m, 3, 3, 1)
		setAIMD(t, m, AIMDConfig{})
		synctest.Wait()
		if len(started) != 3 {
			t.Fatal("disabling AIMD did not wake remaining waiter")
		}
	})
}
