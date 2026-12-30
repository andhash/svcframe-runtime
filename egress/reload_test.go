// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"errors"
	"slices"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

func edit(t *testing.T, m *Manager, change func(*Config)) {
	t.Helper()
	v := m.View()
	change(&v.Config)
	if err := m.Apply(v.Revision, v.Config); err != nil {
		t.Fatal(err)
	}
}

func addPolicy(c *Config) {
	c.Policies["other"] = Policy{Mode: "system"}
}

func TestReloadKeepsFailoverAndRecoveryProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		run := func(fn func(context.Context) error) error {
			return m.Run(t.Context(), "quotes", example, Options{ReplaySafe: true}, fn)
		}
		if err := run(func(ctx context.Context) error {
			if ctx.Value(attemptKey{}).(*attempt).addr == "127.0.0.1" {
				BodyError(ctx, syscall.ECONNRESET)
				return syscall.ECONNRESET
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		before := m.View()
		edit(t, m, addPolicy)
		after := m.View()
		if len(before.Routes) != 2 || before.Routes[0].State != "open" ||
			!slices.Equal(before.Routes, after.Routes) || !slices.Equal(before.Active, after.Active) {
			t.Fatalf("lost failover state: before=%+v after=%+v", before.Routes, after.Routes)
		}

		// Expire the primary's cooldown, then edit while its single probe is outstanding.
		time.Sleep(time.Second)
		err := run(func(ctx context.Context) error {
			if addr := ctx.Value(attemptKey{}).(*attempt).addr; addr != "127.0.0.1" {
				t.Fatalf("probe used %s", addr)
			}
			edit(t, m, func(c *Config) { delete(c.Policies, "other") })
			return run(func(ctx context.Context) error {
				if addr := ctx.Value(attemptKey{}).(*attempt).addr; addr != "::1" {
					t.Fatalf("second recovery probe used %s", addr)
				}
				return nil
			})
		})
		if err != nil {
			t.Fatal(err)
		}
		v := m.View()
		if len(v.Routes) != 2 || v.Routes[0].State != "closed" || v.Routes[0].Attempts != 2 ||
			v.Routes[1].Attempts != 2 || len(v.Active) != 1 || v.Active[0].Address != "127.0.0.1" {
			t.Fatalf("lost probe completion after edit: %+v", v)
		}
	})
}

func TestReloadKeepsCooldown(t *testing.T) {
	m := fixture(t)
	edit(t, m, func(c *Config) {
		c.Policies["quotes"] = Policy{Mode: "system", Breaker: Breaker{1, 1, 60, 60}}
	})
	fail := func(ctx context.Context) error { BodyError(ctx, syscall.ECONNREFUSED); return syscall.ECONNREFUSED }
	if err := m.Run(t.Context(), "quotes", example, Options{}, fail); !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatal(err)
	}
	edit(t, m, addPolicy)
	if err := m.Run(t.Context(), "quotes", example, Options{}, fail); !errors.Is(err, ErrOpen) {
		t.Fatalf("unrelated edit ended cooldown: %v", err)
	}
}

func TestReloadKeepsHostLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		edit(t, m, func(c *Config) { c.Parallel = 1 })
		// Apply must not wait on a running callback. New calls still share its slot.
		err := m.Run(t.Context(), "quotes", example, Options{}, func(context.Context) error {
			edit(t, m, addPolicy)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if err := m.Run(ctx, "other", example, Options{}, func(context.Context) error { return nil }); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("overlapping call on same host after edit: %v", err)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Run(t.Context(), "other", example, Options{}, func(context.Context) error { return nil }); err != nil {
			t.Fatal(err)
		}
		if v := m.View(); len(v.Routes) != 2 || len(v.Active) != 2 {
			t.Fatalf("missing in-flight result: %+v", v)
		}
	})
}

func TestReloadResizesHostLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		resize := func(limit int) { edit(t, m, func(c *Config) { c.Parallel = limit }) }
		resize(1)
		release := make(chan struct{})
		defer func() {
			close(release)
			synctest.Wait()
		}()
		started := 0
		start := func() {
			go func() {
				err := m.Run(t.Context(), "quotes", example, Options{}, func(context.Context) error {
					started++
					<-release
					return nil
				})
				if err != nil {
					t.Error(err)
				}
			}()
			synctest.Wait()
		}
		start()
		start()
		if started != 1 {
			t.Fatalf("started %d, want one", started)
		}
		resize(2)
		synctest.Wait()
		if started != 2 {
			t.Fatalf("increasing limit did not wake waiter, started %d", started)
		}
		resize(1)
		start()
		release <- struct{}{}
		synctest.Wait()
		if started != 2 {
			t.Fatalf("overcommitted after lowering limit: %d", started)
		}
		release <- struct{}{}
		synctest.Wait()
		if started != 3 {
			t.Fatalf("waiter did not start after draining: %d", started)
		}
	})
}

func TestReloadKeepsRetryBudgets(t *testing.T) {
	for _, tc := range []struct {
		name            string
		rate, allowance int
		next            string
	}{
		{"manager", 1, 1, "https://another.test"},
		{"destination", 60, 10, example},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := fixture(t)
				edit(t, m, func(c *Config) {
					c.RetryPerMinute = tc.rate
					c.Policies["quotes"] = Policy{Mode: "system", Attempts: 2}
				})
				attempts := func(url string) int {
					t.Helper()
					n := 0
					err := m.Run(t.Context(), "quotes", url, Options{ReplaySafe: true}, func(ctx context.Context) error {
						n++
						if n == 1 {
							Retry(ctx)
							return errors.New("temporary")
						}
						return nil
					})
					if (err == nil) != (n == 2) {
						t.Fatalf("attempts=%d, error=%v", n, err)
					}
					return n
				}
				for range tc.allowance {
					if n := attempts(example); n != 2 {
						t.Fatalf("unexpected suppression: %d", n)
					}
				}
				if n := attempts(tc.next); n != 1 {
					t.Fatalf("budget not depleted: %d", n)
				}
				edit(t, m, addPolicy)
				if n := attempts(tc.next); n != 1 || m.View().Suppressed != 2 {
					t.Fatalf("edit reset budget: %d attempts, %d suppressed", n, m.View().Suppressed)
				}
				time.Sleep(time.Minute)
				if n := attempts(tc.next); n != 2 {
					t.Fatalf("budget did not refill: %d", n)
				}
			})
		})
	}
}

// A rate change applies prospectively. It cannot grant an immediate burst
// or retroactively accelerate refill since the last attempt.
func TestReloadChangesRetryRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		setRate := func(rate int) { edit(t, m, func(c *Config) { c.RetryPerMinute = rate }) }
		setRate(1)
		g := m.current.Load()
		d := g.target("example.test:443")
		if g.prepareRetry(d) != prepaidRetry {
			t.Fatal("missing initial retry")
		}
		time.Sleep(20 * time.Second)
		setRate(2)
		time.Sleep(15 * time.Second)
		if g.prepareRetry(d) != deniedRetry {
			t.Fatal("new rate applied retroactively")
		}
		time.Sleep(6 * time.Second)
		if g.prepareRetry(d) != prepaidRetry {
			t.Fatal("old operation did not pick up new rate")
		}
		time.Sleep(2 * time.Minute)
		setRate(1)
		setRate(2)
		if g.prepareRetry(d) != prepaidRetry || g.prepareRetry(d) != deniedRetry {
			t.Fatal("rate decrease did not cap accumulated tokens")
		}
	})
}

// Changing an alias keeps the physical route. Reusing the same alias for
// another IP must not inherit the previous IP's health or active binding.
func TestReloadSourceIdentity(t *testing.T) {
	m := fixture(t)
	run := func(fn func(context.Context) error) error {
		return m.Run(t.Context(), "quotes", example, Options{}, fn)
	}
	if err := run(func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	before := m.View()
	edit(t, m, func(c *Config) {
		c.Addresses["primary"] = c.Addresses["a"]
		delete(c.Addresses, "a")
		c.Policies["quotes"] = Policy{Mode: "fixed", Addresses: []string{"primary"}}
	})
	if v := m.View(); len(v.Routes) != 1 || !slices.Equal(v.Routes, before.Routes) || !slices.Equal(v.Active, before.Active) {
		t.Fatal("alias change lost a valid route")
	}
	if err := run(func(context.Context) error {
		edit(t, m, func(c *Config) {
			c.Addresses["primary"] = c.Addresses["b"]
			delete(c.Addresses, "b")
		})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if v := m.View(); len(v.Routes) != 0 || len(v.Active) != 0 {
		t.Fatal("late completion restored the removed source")
	}
	if err := run(func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if v := m.View(); len(v.Routes) != 1 || v.Routes[0].Address != "::1" || v.Routes[0].Attempts != 1 || len(v.Active) != 1 || v.Active[0].Address != "::1" {
		t.Fatalf("replacement IP inherited old state: %+v", v.Routes)
	}
}

func TestReloadConcurrentEdits(t *testing.T) {
	m := fixture(t)
	const workers, requests = 4, 50
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			<-start
			for range requests {
				if err := m.Run(t.Context(), "quotes", example, Options{}, func(context.Context) error { return nil }); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	close(start)
	for i := range 10 {
		edit(t, m, func(c *Config) { c.Parallel = 1 + i%2 })
	}
	wg.Wait()
	v := m.View()
	if len(v.Routes) != 1 || v.Routes[0].Success != workers*requests {
		t.Fatalf("lost successful requests during updates: %+v", v.Routes)
	}
}
