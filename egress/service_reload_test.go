// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// The waiter can predate the first rule, or span several replacements.
// Both ordinary retry backoff and Retry-After must wake on the next trip.
func TestServiceBreakerReloadInterruptsWaits(t *testing.T) {
	for _, mode := range []string{"replace", "enable", "disable-enable", "unrelated"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := fixture(t)
				rule := ServiceBreakerConfig{Enabled: true, FailureThreshold: 1, CooldownMS: 10000}
				if mode != "enable" {
					setService(t, m, rule)
				}
				slots := make(chan struct{}, 1)
				slots <- struct{}{}
				result := make(chan error, 1)
				go func() {
					result <- m.Run(t.Context(), "quotes", example, Options{Slots: slots}, func(context.Context) error {
						return errors.New("unexpected callback")
					})
				}()
				upstream := errors.New("HTTP 429")
				retries := make(chan error, 2)
				for _, delay := range []time.Duration{0, 3 * time.Second} {
					go func() {
						retries <- m.Run(t.Context(), "quotes", example, Options{ReplaySafe: true}, func(ctx context.Context) error {
							_ = serviceResponse(429)(ctx)
							ctx.Value(attemptKey{}).(*attempt).result.delay = delay
							return upstream
						})
					}()
				}
				synctest.Wait()
				if v := m.Metrics(); v.InFlight != 1 || v.RetryBudget.Spent != 0 {
					t.Fatal(v)
				}

				switch mode {
				case "unrelated":
					edit(t, m, addPolicy)
				case "replace":
					for _, jitter := range []int{10, 20} {
						rule.JitterPercent = jitter
						setService(t, m, rule)
					}
				case "disable-enable":
					setService(t, m, ServiceBreakerConfig{})
					setService(t, m, rule)
				case "enable":
					setService(t, m, rule)
				}
				synctest.Wait()
				if len(result) != 0 || len(retries) != 0 || m.Metrics().InFlight != 1 {
					t.Fatal("reload interrupted live waits")
				}
				start := time.Now()
				serviceCall(t, m, 503)
				for range 2 {
					if err := <-retries; err != upstream {
						t.Fatalf("retry lost original error: %v", err)
					}
				}
				if elapsed := time.Since(start); elapsed != 0 {
					t.Errorf("backoff lasted %v after trip", elapsed)
				}
				if err := <-result; err != ErrServiceOpen || time.Since(start) != 0 {
					t.Errorf("slot wait returned %v after %v", err, time.Since(start))
				}
				v := m.Metrics()
				if v.InFlight != 0 || v.Load.Waiting != 0 || v.Load.TimedOut != 0 || v.Load.Rejected != 0 ||
					v.RetryBudget.Spent != 0 || v.RetryBudget.Denied != 0 || len(slots) != 1 ||
					circuit(t, m, "open").Rejected != 1 {
					t.Fatal(v)
				}
			})
		})
	}
}

func TestServiceBreakerReloadInterruptsFIFO(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		edit(t, m, func(c *Config) { c.Parallel = 1 })
		setService(t, m, ServiceBreakerConfig{Enabled: true, FailureThreshold: 2})
		// Hold the original slot until after the updated rule has tripped.
		release := make(chan struct{})
		held := make(chan error, 1)
		defer func() {
			close(release)
			if err := <-held; err != nil || m.Metrics().InFlight != 0 {
				t.Error("initial slot", err, m.Metrics())
			}
		}()
		go func() {
			held <- m.Run(t.Context(), "quotes", example, Options{}, func(context.Context) error { <-release; return nil })
		}()
		synctest.Wait()
		head := make(chan error, 1)
		go func() { head <- m.Run(t.Context(), "quotes", example, Options{}, serviceResponse(503)) }()
		synctest.Wait()
		results := make(chan error, 3)
		for range 3 {
			go func() { results <- m.Run(t.Context(), "quotes", example, Options{}, serviceResponse(200)) }()
		}
		synctest.Wait()
		setService(t, m, ServiceBreakerConfig{Enabled: true, FailureThreshold: 1, CooldownMS: 10000})
		synctest.Wait()
		if v := m.Metrics(); v.Load.Waiting != 4 || v.InFlight != 1 {
			t.Fatal(v)
		}
		// Only the head can run. Its 503 reduces the limit back to one,
		// so the remaining waiters cannot wake via an ordinary slot grant.
		rev, c := m.Configuration()
		c.Parallel = 2
		c.AIMD = AIMDConfig{Enabled: true}
		start := time.Now()
		if err := m.ApplyConfiguration(rev, c); err != nil {
			t.Fatal(err)
		}
		if err := <-head; err != nil {
			t.Fatal(err)
		}
		for range 3 {
			if err := <-results; err != ErrServiceOpen {
				t.Errorf("FIFO wait: %v", err)
			}
		}
		if v := m.Metrics(); v.InFlight != 1 || v.MinLimit != 1 || v.Load.Waiting != 0 || v.Load.TimedOut != 0 ||
			circuit(t, m, "open").Rejected != 3 || time.Since(start) != 0 {
			t.Fatal(v, time.Since(start))
		}
	})
}

// The old callback must not trip the new rule even though the slot waiter
// must hear future openings under that rule.
func TestServiceBreakerReloadIgnoresOldFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		rule := ServiceBreakerConfig{Enabled: true, FailureThreshold: 1}
		setService(t, m, rule)
		slots := make(chan struct{}, 1)
		slots <- struct{}{}
		done := make(chan error, 1)
		err := m.Run(t.Context(), "quotes", example, Options{}, func(ctx context.Context) error {
			go func() { done <- m.Run(t.Context(), "quotes", example, Options{Slots: slots}, serviceResponse(200)) }()
			synctest.Wait()
			rule.JitterPercent = 25
			setService(t, m, rule)
			return serviceResponse(503)(ctx)
		})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if c := circuit(t, m, "closed"); c.Failures != 0 || len(done) != 0 {
			t.Fatal(c)
		}
		<-slots
		if err := <-done; err != nil || len(slots) != 0 || m.Metrics().InFlight != 0 {
			t.Fatal(err, m.Metrics())
		}
	})
}

// A retry can be waiting for an application slot when the rule changes.
// Only the tripped port should wake, with neither retry budget charged.
func TestServiceBreakerReloadRetrySlotIsolation(t *testing.T) {
	for _, relative := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			m := fixture(t)
			setService(t, m, ServiceBreakerConfig{Enabled: true})
			if relative {
				setBudgets(t, m, RelativeBudgets{Retry: &RelativeBudget{Percent: 100}})
			}
			slots := make(chan struct{}, 1)
			other := make(chan error, 1)
			retry := make(chan error, 1)
			upstream := errors.New("retryable failure")
			go func() {
				retry <- m.Run(t.Context(), "quotes", example, Options{ReplaySafe: true, Slots: slots}, func(ctx context.Context) error {
					Retry(ctx)
					return upstream
				})
			}()
			synctest.Wait()
			slots <- struct{}{}
			time.Sleep(200 * time.Millisecond) // past the jittered first backoff
			go func() {
				other <- m.Run(t.Context(), "quotes", "https://example.test:8443", Options{Slots: slots}, serviceResponse(200))
			}()
			synctest.Wait()
			if v := m.Metrics(); v.InFlight != 2 {
				t.Fatal(v)
			}
			setService(t, m, ServiceBreakerConfig{Enabled: true, FailureThreshold: 1})
			synctest.Wait()
			if len(retry) != 0 || len(other) != 0 {
				t.Fatal("rule change woke an operation")
			}
			start := time.Now()
			serviceCall(t, m, 503)
			if err := <-retry; err != upstream || time.Since(start) != 0 {
				t.Fatal(err, time.Since(start))
			}
			synctest.Wait()
			if v := m.Metrics(); v.InFlight != 1 || len(other) != 0 || v.RetryBudget.Spent != 0 || v.RetryBudget.Denied != 0 {
				t.Fatal(v)
			}
			<-slots
			if err := <-other; err != nil || m.Metrics().InFlight != 0 || len(slots) != 0 {
				t.Fatal(err, m.Metrics())
			}
		})
	}
}
