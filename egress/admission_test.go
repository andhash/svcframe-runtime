// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

func setAdmission(t testing.TB, m *Manager, a AdmissionConfig) {
	t.Helper()
	rev, _ := m.Admission()
	if err := m.ApplyAdmission(rev, a); err != nil {
		t.Fatal(err)
	}
}

func TestAdmissionCompatibility(t *testing.T) {
	m := hedgeManager(t)
	setBudgets(t, m, RelativeBudgets{&RelativeBudget{10, 2}, &RelativeBudget{5, 1}})
	rev, a := m.Admission()
	_, c := m.Configuration()
	_, b := m.RelativeBudgets()
	legacy, _ := json.Marshal(struct {
		Configuration
		Budgets RelativeBudgets `json:"relative_budgets"`
	}{c, b})
	raw, _ := json.Marshal(m.current.Load().cfg)
	if string(raw) != string(legacy) || a != (AdmissionConfig{}) {
		t.Fatal("legacy settings changed", string(raw))
	}
	for _, bad := range []AdmissionConfig{
		{MaxQueued: -1}, {MaxQueued: 1000001}, {MaxQueuedPerHost: -1}, {MaxQueuedPerHost: 1000001},
		{MaxQueueWaitMS: -1}, {MaxQueueWaitMS: 120001}, {IdleTTLSeconds: -1}, {IdleTTLSeconds: 604801},
		{ShedWhenBusy: true, MaxQueued: 1}, {ShedWhenBusy: true, MaxQueuedPerHost: 1}, {ShedWhenBusy: true, MaxQueueWaitMS: 1},
	} {
		if err := m.ApplyAdmission(rev, bad); err == nil || err == ErrConflict {
			t.Fatal(bad, err)
		}
	}
	a = AdmissionConfig{MaxQueued: 1000000, MaxQueuedPerHost: 4, MaxQueueWaitMS: 120000, IdleTTLSeconds: 604800}
	setAdmission(t, m, a)
	next, got := m.Admission()
	if next == rev || got != a || m.ApplyAdmission(rev, AdmissionConfig{}) != ErrConflict {
		t.Fatal(next, got)
	}
	for _, err := range []error{m.Apply(next, c.Config), m.ApplySettings(next, c.Settings), m.ApplyConfiguration(next, c), m.ApplyRelativeBudgets(next, b)} {
		if err != nil {
			t.Fatal(err)
		}
	}
	if r, got := m.Admission(); r != next || got != a {
		t.Fatal("legacy edit lost settings", r, got)
	}
	setAdmission(t, m, AdmissionConfig{})
	if r, _ := m.Admission(); r != rev {
		t.Fatal("legacy revision was not restored")
	}
}

// startBlocked waits until Run has either entered the callback or parked
// in the FIFO. Use only inside a synctest bubble.
func startBlocked(t *testing.T, m *Manager, ctx context.Context, host string, release <-chan struct{}, started func()) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- m.Run(ctx, "peer", host, Options{}, func(ctx context.Context) error {
			if started != nil {
				started()
			}
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	synctest.Wait()
	return done
}

func TestAdmissionFIFOAndReload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		edit(t, m, func(c *Config) { c.Parallel = 1; addPolicy(c) })
		setAIMD(t, m, AIMDConfig{Enabled: true})
		setAdmission(t, m, AdmissionConfig{MaxQueuedPerHost: 2, MaxQueued: 3})
		release := make(chan struct{})
		defer close(release)
		var order []int
		start := func(ctx context.Context, i int) <-chan error {
			return startBlocked(t, m, ctx, example, release, func() { order = append(order, i) })
		}
		one := start(t.Context(), 1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		two := start(ctx, 2)
		three := start(t.Context(), 3)
		checkLimit(t, m, 1, 1, 2)
		reject := func(host string) {
			t.Helper()
			now := time.Now()
			_, err := RunHedged(t.Context(), m, "peer", host, Options{ReplaySafe: true}, time.Millisecond, func(context.Context) (int, error) { panic("dispatched shed request") })
			if err != ErrQueueFull || !errors.Is(err, ErrOverloaded) || time.Since(now) != 0 {
				t.Fatal(host, err, time.Since(now))
			}
		}
		reject(example)
		cancel()
		if err := <-two; err != context.Canceled {
			t.Fatal(err)
		}
		four := start(t.Context(), 4)
		other := "https://other.test"
		five := startBlocked(t, m, t.Context(), other, release, nil)
		six := startBlocked(t, m, t.Context(), other, release, nil)
		reject(other) // global cap, only one waiter for other.test
		if stats := m.AdmissionStats(); stats != (AdmissionStats{Destinations: 2, Waiting: 3, Rejected: 2}) {
			t.Fatal(stats)
		}
		// Lowering a cap cannot discard or reorder existing waiters.
		setAdmission(t, m, AdmissionConfig{MaxQueuedPerHost: 1})
		if err := m.Run(t.Context(), "other", example, Options{}, func(context.Context) error { panic("policy bypassed queue") }); err != ErrQueueFull {
			t.Fatal(err)
		}
		if !slices.Equal(order, []int{1}) {
			t.Fatal(order)
		}
		edit(t, m, func(c *Config) { c.Parallel = 2 })
		synctest.Wait()
		// AIMD keeps its learned limit until explicitly disabled.
		if !slices.Equal(order, []int{1}) {
			t.Fatal(order)
		}
		setAIMD(t, m, AIMDConfig{})
		synctest.Wait()
		if !slices.Equal(order, []int{1, 3}) || m.AdmissionStats().Waiting != 1 {
			t.Fatal(order, m.AdmissionStats())
		}
		edit(t, m, func(c *Config) { c.Parallel = 3 })
		synctest.Wait()
		if !slices.Equal(order, []int{1, 3, 4}) || m.AdmissionStats().Waiting != 0 {
			t.Fatal(order, m.AdmissionStats())
		}
		for range 5 {
			release <- struct{}{}
		}
		for _, done := range []<-chan error{one, three, four, five, six} {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		if stats := m.AdmissionStats(); stats.Rejected != 3 || stats.Waiting != 0 || m.HedgeStats().Started != 0 || m.View().Suppressed != 0 {
			t.Fatal(stats)
		}
	})
}

func TestAdmissionCanceledGrant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		edit(t, m, func(c *Config) { c.Parallel = 1 })
		setAdmission(t, m, AdmissionConfig{MaxQueued: 2})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		release := make(chan struct{})
		first := startBlocked(t, m, t.Context(), example, release, nil)
		second := startBlocked(t, m, ctx, example, release, func() { panic("canceled waiter ran") })
		third := startBlocked(t, m, t.Context(), example, release, nil)
		// Hold the state lock through cancellation and a grant. The
		// canceled waiter must pass its reserved slot to the third caller.
		s := &m.state
		s.mu.Lock()
		cancel()
		d := s.hosts["example.test:443"]
		d.limit = 2
		s.admit(d)
		s.mu.Unlock()
		synctest.Wait()
		st := m.AdmissionStats()
		close(release)
		if err := <-second; err != context.Canceled {
			t.Fatal(err)
		}
		if err := <-first; err != nil {
			t.Fatal(err)
		}
		if err := <-third; err != nil {
			t.Fatal(err)
		}
		if st != (AdmissionStats{Destinations: 1}) || d.inFlight != 0 || d.users != 0 || m.View().Routes[0].Attempts != 2 {
			t.Fatal(st, d)
		}
	})
}

func TestAdmissionTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		edit(t, m, func(c *Config) { c.Parallel = 1 })
		setAIMD(t, m, AIMDConfig{Enabled: true})
		setAdmission(t, m, AdmissionConfig{MaxQueuedPerHost: 1, MaxQueueWaitMS: 100})
		release := make(chan struct{})
		defer close(release)
		first := startBlocked(t, m, t.Context(), example, release, nil)
		check := func(ctx context.Context, slots chan struct{}, want error, delay time.Duration) {
			t.Helper()
			start := time.Now()
			err := m.Run(ctx, "peer", example, Options{Slots: slots}, func(context.Context) error { panic("expired waiter dispatched") })
			if err != want || time.Since(start) != delay {
				t.Fatal(err, time.Since(start))
			}
		}
		canceled, stop := context.WithCancel(t.Context())
		stop()
		check(canceled, nil, context.Canceled, 0)
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
		defer cancel()
		check(ctx, nil, context.DeadlineExceeded, 30*time.Millisecond)
		check(t.Context(), nil, ErrQueueTimeout, 100*time.Millisecond)
		checkLimit(t, m, 1, 1, 0)
		// The host and application slot share one timer.
		time.AfterFunc(60*time.Millisecond, func() { release <- struct{}{} })
		check(t.Context(), make(chan struct{}), ErrQueueTimeout, 100*time.Millisecond)
		if err := <-first; err != nil {
			t.Fatal(err)
		}
		checkLimit(t, m, 1, 0, 0)
		if stats := m.AdmissionStats(); stats.TimedOut != 2 || stats.Rejected != 0 || !errors.Is(ErrQueueTimeout, ErrOverloaded) {
			t.Fatal(stats)
		}
		if v := m.View(); v.Routes[0].Attempts != 1 || v.Routes[0].Success != 1 || v.Suppressed != 0 {
			t.Fatal(v)
		}
	})
}

func TestAdmissionShedWhenBusy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		edit(t, m, func(c *Config) { c.Parallel = 1 })
		setAdmission(t, m, AdmissionConfig{ShedWhenBusy: true})
		setBudgets(t, m, RelativeBudgets{Retry: &RelativeBudget{Percent: 50}})
		slots := make(chan struct{}, 1)
		now := time.Now()
		reject := func(url string) {
			t.Helper()
			err := m.Run(t.Context(), "peer", url, Options{ReplaySafe: true, Slots: slots}, func(context.Context) error { panic("unexpected admission") })
			if err != ErrQueueFull {
				t.Fatal(err)
			}
		}
		err := m.Run(t.Context(), "peer", example, Options{Slots: slots}, func(context.Context) error {
			reject(example)
			reject("https://another.test")
			return nil
		})
		if err != nil || time.Since(now) != 0 || len(slots) != 0 || m.state.credit.retry != 50 {
			t.Fatal(err, time.Since(now), len(slots), m.state.credit)
		}
		if m.AdmissionStats().Rejected != 2 || len(m.View().Routes) != 1 {
			t.Fatal(m.AdmissionStats())
		}
	})
}

func TestAdmissionRetryBudget(t *testing.T) {
	for _, relative := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			m := hedgeManager(t)
			edit(t, m, func(c *Config) { c.RetryPerMinute = 1 })
			setAdmission(t, m, AdmissionConfig{MaxQueueWaitMS: 10})
			if relative {
				setBudgets(t, m, RelativeBudgets{Retry: &RelativeBudget{Percent: 100}})
			}
			slots := make(chan struct{}, 1)
			time.AfterFunc(10*time.Millisecond, func() { slots <- struct{}{} })
			attempts := 0
			err := m.Run(t.Context(), "peer", example, Options{ReplaySafe: true, Slots: slots}, func(ctx context.Context) error {
				attempts++
				Retry(ctx)
				return syscall.EAGAIN
			})
			if attempts != 1 || !errors.Is(err, ErrQueueTimeout) || !errors.Is(err, syscall.EAGAIN) || m.View().Suppressed != 0 {
				t.Fatal(attempts, err)
			}
			g := m.current.Load()
			d := g.hosts["example.test:443"]
			if g.prepareRetry(d) != pendingRetry || !g.account(d, pendingRetry) || g.prepareRetry(d) != deniedRetry {
				t.Fatal("shed retry spent credit or overdrawn")
			}
		})
	}
}

func TestAdmissionBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		edit(t, m, func(c *Config) { c.Parallel = 4 })
		setAdmission(t, m, AdmissionConfig{MaxQueuedPerHost: 12})
		release := make(chan struct{})
		var wg sync.WaitGroup
		var started, shed atomic.Int32
		for range 100 {
			wg.Go(func() {
				err := m.Run(t.Context(), "peer", example, Options{}, func(context.Context) error { started.Add(1); <-release; return nil })
				if err == ErrQueueFull {
					shed.Add(1)
				} else if err != nil {
					t.Error(err)
				}
			})
		}
		synctest.Wait()
		stats := m.AdmissionStats()
		before := started.Load()
		close(release)
		wg.Wait()
		if stats.Waiting != 12 || stats.Rejected != 84 || shed.Load() != 84 || before != 4 || started.Load() != 16 || m.AdmissionStats().Waiting != 0 {
			t.Fatal(stats, before, started.Load(), shed.Load())
		}
	})
}

func TestIdleTTLReclaimsCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		if err := m.Run(t.Context(), "peer", "https://bad%xx", Options{}, func(context.Context) error { panic("invalid URL dispatched") }); err == nil || m.AdmissionStats().Destinations != 0 {
			t.Fatal("invalid endpoint occupied a destination", err)
		}
		run := func(i int) error {
			return m.Run(t.Context(), "peer", fmt.Sprintf("https://peer%d.test", i), Options{}, func(context.Context) error { return nil })
		}
		for i := range 512 {
			if err := run(i); err != nil {
				t.Fatal(i, err)
			}
		}
		time.Sleep(24 * time.Hour)
		if err := run(512); err != ErrBusy {
			t.Fatal("default TTL must be disabled", err)
		}
		setAdmission(t, m, AdmissionConfig{IdleTTLSeconds: 2})
		time.Sleep(time.Second)
		if err := run(0); err != nil {
			t.Fatal(err)
		}
		edit(t, m, addPolicy)
		if err := run(512); err != ErrBusy {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		// New traffic itself must reclaim stale hosts before the hard limit.
		if err := run(512); err != nil {
			t.Fatal(err)
		}
		if got := m.AdmissionStats(); got != (AdmissionStats{Destinations: 2, Evicted: 511}) {
			t.Fatal(got)
		}
		v := m.View()
		if len(v.Active) != 2 || len(v.Routes) != 2 || v.Routes[0].Attempts != 2 {
			t.Fatal(v.Routes)
		}
		setAdmission(t, m, AdmissionConfig{})
		time.Sleep(24 * time.Hour)
		if len(m.View().Routes) != 2 {
			t.Fatal("disabled TTL still evicts")
		}
	})
}

func TestIdleTTLCleansState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		setAdmission(t, m, AdmissionConfig{IdleTTLSeconds: 2})
		setAIMD(t, m, AIMDConfig{Enabled: true})
		setBudgets(t, m, RelativeBudgets{Retry: &RelativeBudget{Percent: 25}})
		rev, c := m.Settings()
		c.FailureWindows["peer"] = FailureWindow{Size: 4, MinSamples: 2, FailurePercent: 50}
		if err := m.ApplySettings(rev, c); err != nil {
			t.Fatal(err)
		}
		rev, _ = m.Admission()
		complete(t, m, "peer", example, nil)
		complete(t, m, "peer", example, context.DeadlineExceeded)
		checkLimit(t, m, 4, 0, 0)
		const host = "example.test:443"
		g := m.current.Load()
		w := g.paths["peer"].windows["system"]
		if w.hosts[host] == nil || g.hosts[host].credit.retry != 50 {
			t.Fatal("missing initial state")
		}
		time.Sleep(2 * time.Second)
		if limits := m.AdaptiveLimits(); len(limits) != 0 {
			t.Fatal(limits)
		}
		if v := m.View(); v.Revision != rev || len(v.Routes) != 0 || len(v.Active) != 0 || len(w.hosts) != 0 || len(g.hosts) != 0 || g.credit.retry != 50 {
			t.Fatal(v)
		}
		complete(t, m, "peer", example, nil)
		checkLimit(t, m, 8, 0, 0)
		if g.hosts[host].credit.retry != 25 || w.hosts[host].count != 1 || m.View().Routes[0].Attempts != 1 {
			t.Fatal("destination inherited earlier lifetime")
		}
	})
}

func TestIdleTTLPinsOperations(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		edit(t, m, func(c *Config) { c.Parallel = 1 })
		setAdmission(t, m, AdmissionConfig{MaxQueued: 1})
		release := make(chan struct{})
		first := startBlocked(t, m, t.Context(), example, release, nil)
		second := startBlocked(t, m, t.Context(), example, release, nil)
		setAdmission(t, m, AdmissionConfig{IdleTTLSeconds: 1, MaxQueued: 1})
		edit(t, m, addPolicy)
		time.Sleep(2 * time.Second)
		if st := m.AdmissionStats(); st.Waiting != 1 || st.Destinations != 1 || st.Evicted != 0 {
			t.Fatal(st)
		}
		close(release)
		for _, done := range []<-chan error{first, second} {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		// During Retry-After there are no slots or waiters holding the host.
		time.AfterFunc(1500*time.Millisecond, func() {
			if v := m.View(); len(v.Routes) != 1 || v.Routes[0].Attempts != 3 {
				t.Error("evicted during backoff", v.Routes)
			}
		})
		n := 0
		err := m.Run(t.Context(), "peer", example, Options{ReplaySafe: true}, func(ctx context.Context) error {
			n++
			if n == 1 {
				ctx.Value(attemptKey{}).(*attempt).result = outcome{reason: "http_503", retry: true, delay: 2 * time.Second}
				return syscall.EAGAIN
			}
			return nil
		})
		if err != nil || n != 2 || m.View().Routes[0].Attempts != 4 {
			t.Fatal(n, err)
		}
		time.Sleep(time.Second)
		if v := m.View(); len(v.Routes) != 0 || m.AdmissionStats().Evicted != 1 {
			t.Fatal(v)
		}
	})
}

func TestIdleTTLHedgeAndReload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		setAdmission(t, m, AdmissionConfig{IdleTTLSeconds: 1})
		complete(t, m, "peer", example, nil)
		var calls atomic.Int32
		got, err := RunHedged(t.Context(), m, "peer", example, Options{ReplaySafe: true}, time.Second, func(ctx context.Context) (int, error) {
			if calls.Add(1) == 1 {
				<-ctx.Done()
				return 0, ctx.Err()
			}
			time.Sleep(time.Second)
			edit(t, m, addPolicy)
			if st := m.AdmissionStats(); st.Destinations != 1 || st.Evicted != 0 {
				t.Error(st)
			}
			return 42, nil
		})
		if got != 42 || err != nil || calls.Load() != 2 {
			t.Fatal(got, err, calls.Load())
		}
		time.Sleep(time.Second)
		if got := m.AdmissionStats(); got.Evicted != 1 || got.Destinations != 0 || m.HedgeStats().Won != 1 {
			t.Fatal(got, m.HedgeStats())
		}
	})
}

func TestIdleTTLCooldown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		edit(t, m, func(c *Config) { c.Policies["peer"] = Policy{Mode: "system", Breaker: Breaker{1, 1, 5, 5}} })
		setAdmission(t, m, AdmissionConfig{IdleTTLSeconds: 1})
		complete(t, m, "peer", example, syscall.ECONNRESET)
		time.Sleep(2 * time.Second)
		if err := m.Run(t.Context(), "peer", example, Options{}, func(context.Context) error { panic("cooldown bypassed") }); err != ErrOpen {
			t.Fatal(err)
		}
		time.Sleep(3 * time.Second)
		if got := m.AdmissionStats(); got.Destinations != 0 || got.Evicted != 1 {
			t.Fatal(got)
		}
	})
}
