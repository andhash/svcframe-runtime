// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

func setBudgets(t testing.TB, m *Manager, b RelativeBudgets) {
	t.Helper()
	rev, _ := m.RelativeBudgets()
	if err := m.ApplyRelativeBudgets(rev, b); err != nil {
		t.Fatal(err)
	}
}

func TestRelativeBudgetCompatibility(t *testing.T) {
	m := hedgeManager(t)
	rev, s := m.Settings()
	// Keep pre-v0.4.1 positional literals and normalized revisions.
	c := Configuration{s, AIMDConfig{true, 1, 2, 50, 0}}
	if err := m.ApplyConfiguration(rev, c); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(c)
	before, b := m.RelativeBudgets()
	if b != (RelativeBudgets{}) || before != fmt.Sprintf("%x", sha256.Sum256(raw)) {
		t.Fatal(before, b)
	}
	b = RelativeBudgets{Retry: &RelativeBudget{Percent: 10}, Hedge: &RelativeBudget{Percent: 5}}
	if err := m.ApplyRelativeBudgets(before, b); err != nil {
		t.Fatal(err)
	}
	b.Retry.Percent = 99
	b.Hedge.Percent = 99
	next, got := m.RelativeBudgets()
	if next == before || got.Retry.Percent != 10 || got.Hedge.Percent != 5 || got.Hedge.Burst != 10 {
		t.Fatal("input aliases, defaults or revision")
	}
	if err := m.ApplyRelativeBudgets(before, b); err != ErrConflict {
		t.Fatal(err)
	}
	got.Retry.Percent = 1
	got.Hedge.Percent = 2
	if err := m.ApplyConfiguration(next, c); err != nil {
		t.Fatal(err)
	}
	if err := m.ApplySettings(next, s); err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(next, s.Config); err != nil {
		t.Fatal(err)
	}
	if same, b := m.RelativeBudgets(); same != next || b.Retry.Percent != 10 || b.Hedge.Percent != 5 {
		t.Fatal("snapshot or legacy edit changed settings")
	}
	setBudgets(t, m, RelativeBudgets{})
	if r, _ := m.Configuration(); r != before {
		t.Fatal("legacy revision not restored")
	}
}

func TestRelativeBudgetValidation(t *testing.T) {
	m := fixture(t)
	rev, _ := m.RelativeBudgets()
	for _, r := range []RelativeBudget{{Percent: -1}, {Percent: 101}, {Percent: 1, Burst: -1}, {Percent: 1, Burst: 3601}} {
		for _, b := range []RelativeBudgets{{Retry: &r}, {Hedge: &r}} {
			if err := m.ApplyRelativeBudgets(rev, b); err == nil || errors.Is(err, ErrConflict) {
				t.Fatalf("invalid budget %+v: %v", r, err)
			}
		}
	}
	if err := m.ApplyRelativeBudgets(rev, RelativeBudgets{Retry: &RelativeBudget{Percent: 100, Burst: 3600}, Hedge: &RelativeBudget{}}); err != nil {
		t.Fatal(err)
	}
}

func TestRelativeBudgetRatios(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		edit(t, m, func(c *Config) { c.RetryPerMinute = 1 })
		setBudgets(t, m, RelativeBudgets{Retry: &RelativeBudget{Percent: 33}, Hedge: &RelativeBudget{Percent: 17}})
		var calls atomic.Int32
		safe := Options{ReplaySafe: true}
		// Force slow primaries and fail every copy. Retrying a failed
		// pair would feed back into the traffic budget.
		for i := 1; i <= 100; i++ {
			_, err := RunHedged(t.Context(), m, "peer", example, safe, time.Millisecond, func(ctx context.Context) (int, error) {
				calls.Add(1)
				time.Sleep(2 * time.Millisecond)
				return 0, syscall.EINVAL
			})
			if !errors.Is(err, syscall.EINVAL) || int(m.HedgeStats().Started) != i*17/100 {
				t.Fatal(i, err, m.HedgeStats())
			}
		}
		if calls.Load() != 117 || m.View().Suppressed != 83 {
			t.Fatal(calls.Load(), m.View().Suppressed)
		}

		// Start fresh to check the exact retry boundary, including carry.
		m = hedgeManager(t)
		setBudgets(t, m, RelativeBudgets{Retry: &RelativeBudget{Percent: 33}})
		rev, _ := m.RelativeBudgets()
		attempts := 0
		for i := 1; i <= 100; i++ {
			err := m.Run(t.Context(), "peer", example, safe, func(ctx context.Context) error {
				attempts++
				Retry(ctx)
				return syscall.EAGAIN
			})
			if err != syscall.EAGAIN || attempts != i+i*33/100 {
				t.Fatal(i, err, attempts)
			}
			time.Sleep(time.Hour) // no time-based refill, even after idle periods
		}
		if v := m.View(); v.Revision != rev || v.Suppressed != 100 || v.Routes[0].Retries != 33 {
			t.Fatal(v)
		}
	})
}

func TestRelativeBudgetIndependent(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		retry, hedge            *RelativeBudget
		wantRetries, wantHedges int
	}{
		{"both", &RelativeBudget{Percent: 50}, &RelativeBudget{Percent: 50}, 2, 1},
		{"fixed retries", nil, &RelativeBudget{Percent: 100}, 1, 2},
		{"fixed hedges", &RelativeBudget{Percent: 100}, nil, 2, 1},
		{"disable", &RelativeBudget{}, &RelativeBudget{}, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := hedgeManager(t)
				edit(t, m, func(c *Config) { c.RetryPerMinute = 1 })
				setBudgets(t, m, RelativeBudgets{Retry: tc.retry, Hedge: tc.hedge})
				safe := Options{ReplaySafe: true}
				retries := 0
				for range 2 {
					_, err := RunHedged(t.Context(), m, "peer", example, safe, time.Millisecond, func(ctx context.Context) (int, error) {
						time.Sleep(2 * time.Millisecond)
						return 1, nil
					})
					if err != nil {
						t.Fatal(err)
					}
					calls := 0
					err = m.Run(t.Context(), "peer", example, safe, func(ctx context.Context) error {
						calls++
						if calls == 1 {
							Retry(ctx)
							return syscall.EAGAIN
						}
						retries++
						return nil
					})
					if err != nil && err != syscall.EAGAIN {
						t.Fatal(err)
					}
				}
				if h := m.HedgeStats(); int(h.Started) != tc.wantHedges || retries != tc.wantRetries {
					t.Fatalf("hedges=%d retries=%d", h.Started, retries)
				}
			})
		})
	}
}

func TestRelativeBudgetReload(t *testing.T) {
	m := hedgeManager(t)
	b := RelativeBudgets{Retry: &RelativeBudget{Percent: 25, Burst: 2}, Hedge: &RelativeBudget{Percent: 50, Burst: 2}}
	setBudgets(t, m, b)
	g := m.current.Load()
	d := g.target("example.test:443")
	check := func(retry, hedge int) {
		t.Helper()
		want := relativeCredit{retry, hedge}
		if g.credit != want || d.credit != want {
			t.Fatalf("manager=%+v host=%+v want=%+v", g.credit, d.credit, want)
		}
	}
	complete(t, m, "peer", example, nil)
	edit(t, m, func(c *Config) { c.Parallel++; c.RetryPerMinute++; addPolicy(c) })
	setAIMD(t, m, AIMDConfig{Enabled: true})
	check(25, 50)
	b.Retry.Percent = 50
	setBudgets(t, m, b)
	check(25, 50)
	complete(t, m, "other", example, nil)
	check(75, 100)
	for range 10 {
		complete(t, m, "peer", example, nil)
	}
	check(200, 200)
	b.Retry.Burst = 1
	b.Hedge.Burst = 3
	setBudgets(t, m, b)
	check(100, 200)
	b.Retry.Percent = 0
	b.Hedge = nil
	setBudgets(t, m, b)
	check(0, 0)
	setBudgets(t, m, RelativeBudgets{Retry: &RelativeBudget{Percent: 100}, Hedge: &RelativeBudget{Percent: 100}})
	check(0, 0)
}

func TestRelativeBudgetFailoverAndOpenRoute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		setBudgets(t, m, RelativeBudgets{Retry: &RelativeBudget{Percent: 100}, Hedge: &RelativeBudget{Percent: 100}})
		g := m.current.Load()
		err := m.Run(t.Context(), "quotes", example, Options{ReplaySafe: true}, func(ctx context.Context) error {
			BodyError(ctx, syscall.ECONNRESET)
			return syscall.ECONNRESET
		})
		if err != syscall.ECONNRESET || len(m.View().Routes) != 2 {
			t.Fatal(err)
		}
		for range 4 {
			if err := m.Run(t.Context(), "quotes", example, Options{}, func(context.Context) error { return nil }); err != ErrOpen {
				t.Fatal(err)
			}
		}
		if g.credit != (relativeCredit{0, 100}) {
			t.Fatal("rejected calls or retries earned credit", g.credit)
		}
		// Only a primary admission can fund a retry. A blocked hedge
		// does not consume its token or start after space becomes available.
		edit(t, m, func(c *Config) {
			c.Parallel = 1
			addPolicy(c)
			c.Policies["other"] = Policy{Mode: "system", Attempts: 2}
		})
		_, err = RunHedged(t.Context(), m, "other", example, Options{ReplaySafe: true}, time.Millisecond, func(context.Context) (int, error) {
			time.Sleep(2 * time.Millisecond)
			return 1, nil
		})
		if err != nil || m.HedgeStats().Started != 0 || g.credit != (relativeCredit{100, 200}) {
			t.Fatal(err, g.credit)
		}
	})
}

func TestRelativeBudgetConcurrent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		setBudgets(t, m, RelativeBudgets{Retry: &RelativeBudget{Percent: 25, Burst: 100}, Hedge: &RelativeBudget{Percent: 5}})
		var wg sync.WaitGroup
		var retries atomic.Int32
		for i := range 200 {
			wg.Go(func() {
				calls := 0
				err := m.Run(t.Context(), "peer", fmt.Sprintf("https://peer%d.test", i%2), Options{ReplaySafe: true}, func(ctx context.Context) error {
					calls++
					if calls == 1 {
						Retry(ctx)
						return syscall.EAGAIN
					}
					retries.Add(1)
					return nil
				})
				if err != nil && err != syscall.EAGAIN {
					t.Error(err)
				}
			})
		}
		for range 5 {
			edit(t, m, func(c *Config) { c.Parallel++ })
		}
		wg.Wait()
		v := m.View()
		if retries.Load() != 50 || v.Suppressed != 150 || len(v.Routes) != 2 || v.Routes[0].Retries != 25 || v.Routes[1].Retries != 25 {
			t.Fatal(retries.Load(), v)
		}
	})
}

// Two operations can both see credit before they acquire their slots.
// Re-check at route selection and charge neither a blocked retry nor a
// request rejected by an open circuit.
func TestRelativeBudgetReservations(t *testing.T) {
	m := hedgeManager(t)
	setBudgets(t, m, RelativeBudgets{Retry: &RelativeBudget{Percent: 50, Burst: 1}})
	g := m.current.Load()
	d := g.target("example.test:443")
	for range 2 {
		complete(t, m, "peer", example, nil)
	}
	one, two := g.prepareRetry(d), g.prepareRetry(d)
	if one != pendingRetry || two != pendingRetry {
		t.Fatal("early debit", one, two)
	}
	if l := g.pick(d, "example.test:443", "peer", map[string]bool{"system": true}, one); l.route != nil || d.credit.retry != 100 {
		t.Fatal("spent on ineligible route")
	}
	if l := g.pick(d, "example.test:443", "peer", nil, one); l.route == nil {
		t.Fatal("first retry denied")
	}
	if l := g.pick(d, "example.test:443", "peer", nil, two); l.route != nil || g.suppressed != 1 {
		t.Fatal("overspent last token")
	}
	for range 2 {
		complete(t, m, "peer", example, nil)
	}
	queued := g.prepareRetry(d)
	setBudgets(t, m, RelativeBudgets{})
	if l := g.pick(d, "example.test:443", "peer", nil, queued); l.route == nil || d.budget.tokens != 9 {
		t.Fatal("queued retry missed live change")
	}
}

func TestRelativeBudgetWaitCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		setBudgets(t, m, RelativeBudgets{Retry: &RelativeBudget{Percent: 100, Burst: 2}})
		slots := make(chan struct{}, 1)
		var n atomic.Int32
		// Fill the shared slot during the retry's backoff.
		go func() { time.Sleep(10 * time.Millisecond); slots <- struct{}{} }()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err := m.Run(ctx, "peer", example, Options{ReplaySafe: true, Slots: slots}, func(ctx context.Context) error {
			n.Add(1)
			Retry(ctx)
			return syscall.EAGAIN
		})
		if err != context.DeadlineExceeded || n.Load() != 1 {
			t.Fatal(err, n.Load())
		}
		g := m.current.Load()
		if g.credit.retry != 100 || g.target("example.test:443").credit.retry != 100 {
			t.Fatal("charged canceled wait")
		}
	})
}

func TestRelativeBudgetIsolation(t *testing.T) {
	m := hedgeManager(t)
	setBudgets(t, m, RelativeBudgets{Retry: &RelativeBudget{Percent: 50, Burst: 1}, Hedge: &RelativeBudget{Percent: 50, Burst: 1}})
	g := m.current.Load()
	a, b := g.target("a.test:443"), g.target("b.test:443")
	g.account(a, primary)
	g.account(b, primary)
	if g.prepareRetry(a) != deniedRetry || g.spendHedge(b) || g.credit != (relativeCredit{100, 100}) {
		t.Fatal("destination borrowed credit or spent global funds")
	}
	g.account(a, primary)
	g.account(b, primary)
	if !g.spendHedge(a) || g.spendHedge(b) || b.credit.hedge != 100 || g.credit.retry != 100 {
		t.Fatal("global ceiling or independent balances violated")
	}
}

// Compare exact traffic ratios with cumulative counts. A large burst cap
// avoids clipping so an extra attempt is allowed iff its ordinal fits.
func FuzzRelativeBudgets(f *testing.F) {
	f.Add(uint8(50), uint8(33), []byte{0, 0, 1, 2, 0, 2, 1, 1, 0})
	f.Add(uint8(100), uint8(0), []byte{0, 1, 1, 2, 0, 0, 2, 1})
	f.Fuzz(func(t *testing.T, retry, hedge uint8, ops []byte) {
		if len(ops) > 2048 {
			return
		}
		rp, hp := int(retry)%101, int(hedge)%101
		s := managerState{relative: RelativeBudgets{Retry: &RelativeBudget{Percent: rp, Burst: 2048}, Hedge: &RelativeBudget{Percent: hp, Burst: 2048}}}
		d := new(destination)
		primaries, retries, hedges, denied := 0, 0, 0, 0
		for i, op := range ops {
			switch op % 3 {
			case 0:
				primaries++
				s.account(d, primary)
			case 1:
				kind := s.prepareRetry(d)
				ok := kind != deniedRetry && s.account(d, kind)
				if ok != (100*(retries+1) <= primaries*rp) {
					t.Fatal("retry", i)
				}
				if ok {
					retries++
				} else {
					denied++
				}
			case 2:
				ok := s.spendHedge(d)
				if ok != (100*(hedges+1) <= primaries*hp) {
					t.Fatal("hedge", i)
				}
				if ok {
					hedges++
				} else {
					denied++
				}
			}
			if s.suppressed != uint64(denied) || s.credit != d.credit {
				t.Fatal(i, s.suppressed, s.credit, d.credit)
			}
		}
	})
}
