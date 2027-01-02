// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func setRecovery(t testing.TB, m *Manager, config AIMDRecoveryConfig) {
	t.Helper()
	rev, _ := m.AIMDRecovery()
	if err := m.ApplyAIMDRecovery(rev, config); err != nil {
		t.Fatal(err)
	}
}

func TestAIMDRecoveryCompatibility(t *testing.T) {
	m := fixture(t)
	// v0.5.1 positional literals must keep compiling and hashing identically.
	rev, settings := m.Settings()
	cfg := Configuration{settings, AIMDConfig{true, 1, 10, 50, 0}}
	if err := m.ApplyConfiguration(rev, cfg); err != nil {
		t.Fatal(err)
	}
	legacy, _ := json.Marshal(cfg)
	before, initial := m.AIMDRecovery()
	if initial != (AIMDRecoveryConfig{}) || before != fmt.Sprintf("%x", sha256.Sum256(legacy)) {
		t.Fatal(before, initial)
	}
	complete(t, m, "quotes", example, context.DeadlineExceeded)
	for range 9 {
		complete(t, m, "quotes", example, nil)
	}
	checkLimit(t, m, 4, 0, 0)
	complete(t, m, "quotes", example, nil)
	checkLimit(t, m, 5, 0, 0)
	for _, bad := range []AIMDRecoveryConfig{
		{SuccessThreshold: -1}, {SuccessThreshold: 10001}, {CooldownMS: -1}, {CooldownMS: 120001},
	} {
		bad.Enabled = true
		if err := m.ApplyAIMDRecovery(before, bad); err == nil || err == ErrConflict {
			t.Fatal(bad, err)
		}
	}
	setRecovery(t, m, AIMDRecoveryConfig{Enabled: true})
	rev, c := m.AIMDRecovery()
	if c != (AIMDRecoveryConfig{Enabled: true, SuccessThreshold: 2, CooldownMS: 1000}) || rev == before {
		t.Fatal(rev, c)
	}
	if err := m.ApplyAIMDRecovery(before, AIMDRecoveryConfig{}); err != ErrConflict {
		t.Fatal(err)
	}
	setRecovery(t, m, AIMDRecoveryConfig{Enabled: true, SuccessThreshold: 10000, CooldownMS: 120000})
	setRecovery(t, m, AIMDRecoveryConfig{})
	if rev, _ := m.AIMDRecovery(); rev != before {
		t.Fatal("failed to restore v0.5.1 revision")
	}
	checkLimit(t, m, 5, 0, 0)
}

func TestAIMDRecoveryOutage(t *testing.T) {
	m := fixture(t)
	edit(t, m, func(c *Config) { c.Parallel = 16; addPolicy(c) })
	setRecovery(t, m, AIMDRecoveryConfig{Enabled: true})
	complete(t, m, "quotes", example, context.DeadlineExceeded)
	if m.AdaptiveLimits() != nil {
		t.Fatal("recovery enabled AIMD implicitly")
	}
	setAIMD(t, m, AIMDConfig{Enabled: true})
	statuses := make(chan int, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(<-statuses) }))
	defer srv.Close()
	run := func(status, count int) {
		t.Helper()
		for range count {
			statuses <- status
			if err := m.Run(t.Context(), "other", srv.URL, Options{}, getFrom(srv)); err != nil {
				t.Fatal(err)
			}
		}
	}
	limit := func(want int) {
		t.Helper()
		v := m.Metrics()
		if v.MinLimit != want || v.MaxLimit != 16 || v.InFlight != 0 || v.Load.Waiting != 0 {
			t.Fatal(v)
		}
	}
	run(503, 12)
	limit(1)
	run(200, 1)
	run(500, 1) // neutral
	limit(1)
	run(200, 1)
	limit(2)
	run(200, 12)
	limit(8) // floor((1 + 16) / 2)
	run(200, 9)
	limit(8)
	run(200, 1)
	limit(9)
	run(200, 70)
	limit(16)
	run(429, 1)
	limit(8)
	run(200, 2)
	limit(9) // independent outage after reaching the previous limit
	if v := m.Metrics(); v.Increases != 16 || v.Decreases != 5 || v.Open != 0 {
		t.Fatal(v)
	}
}

func TestAIMDRecoveryRelapse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		edit(t, m, addPolicy)
		setAIMD(t, m, AIMDConfig{Enabled: true, SuccessThreshold: 6, TargetLatencyMS: 20})
		setRecovery(t, m, AIMDRecoveryConfig{Enabled: true, CooldownMS: 500})
		overload := func() { complete(t, m, "quotes", example, context.DeadlineExceeded) }
		success := func(n int) {
			for range n {
				complete(t, m, "other", example, nil)
			}
		}
		overload()
		success(1)
		edit(t, m, func(c *Config) { c.RetryPerMinute++ })
		success(1)
		checkLimit(t, m, 5, 0, 0)
		// A slow success is also a relapse. Ordinary additive growth continues.
		err := m.Run(t.Context(), "quotes", example, Options{}, func(context.Context) error { time.Sleep(21 * time.Millisecond); return nil })
		if err != nil {
			t.Fatal(err)
		}
		success(5)
		checkLimit(t, m, 2, 0, 0)
		success(1)
		checkLimit(t, m, 3, 0, 0)
		time.Sleep(400 * time.Millisecond)
		overload()
		time.Sleep(400 * time.Millisecond)
		overload() // renew protection at the floor without any new successes
		time.Sleep(499 * time.Millisecond)
		success(2)
		checkLimit(t, m, 1, 0, 0)
		time.Sleep(time.Millisecond)
		success(1)
		checkLimit(t, m, 2, 0, 0)
		success(2)
		checkLimit(t, m, 3, 0, 0)
		// Relapse after partial progress must also protect a different epoch.
		success(1)
		overload()
		success(2)
		checkLimit(t, m, 1, 0, 0)
	})
}

func TestAIMDRecoveryEpochAndIsolation(t *testing.T) {
	m := fixture(t)
	setAIMD(t, m, AIMDConfig{Enabled: true})
	setRecovery(t, m, AIMDRecoveryConfig{Enabled: true})
	slow := func(url string) { complete(t, m, "quotes", url, context.DeadlineExceeded) }
	ok := func(url string) { complete(t, m, "quotes", url, nil) }
	slow(example)
	ok(example)
	// A settings change invalidates both old feedback and partial credit.
	err := m.Run(t.Context(), "quotes", example, Options{}, func(ctx context.Context) error {
		setRecovery(t, m, AIMDRecoveryConfig{Enabled: true, SuccessThreshold: 1})
		BodyError(ctx, context.DeadlineExceeded)
		return context.DeadlineExceeded
	})
	if err != context.DeadlineExceeded {
		t.Fatal(err)
	}
	ok(example)
	checkLimit(t, m, 4, 0, 0)
	slow(example)
	ok(example)
	checkLimit(t, m, 3, 0, 0)
	slow(example)
	ok(example)
	checkLimit(t, m, 1, 0, 0)
	const other = "https://z.test"
	slow(other)
	ok(other)
	if v := m.AdaptiveLimits(); len(v) != 2 || v[0].Limit != 1 || v[1].Limit != 5 {
		t.Fatal("protection leaked between hosts", v)
	}
}

func TestAIMDRecoveryStaleFeedback(t *testing.T) {
	s := managerState{parallel: 8, aimd: AIMDConfig{Enabled: true, MinLimit: 1, SuccessThreshold: 3, DecreasePercent: 50},
		recovery: AIMDRecoveryConfig{Enabled: true, SuccessThreshold: 1, CooldownMS: 1000}}
	d := destination{limit: 8}
	old := lease{dest: &d}
	now := time.Now()
	s.observe(old, "http_503", 0, now)
	s.observe(old, "", 0, now)
	s.observe(old, "http_429", 0, now)
	if d.limit != 4 || d.recovery.progress || !d.recovery.blockedUntil.IsZero() {
		t.Fatal(d.limit, d.recovery)
	}
	s.observe(lease{dest: &d, limitEpoch: d.epoch}, "", 0, now)
	if d.limit != 5 {
		t.Fatal(d.limit)
	}
	// A recovery threshold above the ordinary one must not slow growth.
	s.recovery.SuccessThreshold = 10
	for range 3 {
		s.observe(lease{dest: &d, limitEpoch: d.epoch}, "", 0, now)
	}
	if d.limit != 6 {
		t.Fatal(d.limit)
	}
}

func TestAIMDRecoveryConcurrentEdits(t *testing.T) {
	m := fixture(t)
	setAIMD(t, m, AIMDConfig{Enabled: true})
	var workers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			for i := range 50 {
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
				if v := m.Metrics(); v.MinLimit < 1 || v.MaxLimit > 8 {
					t.Error(v)
					return
				}
			}
		})
	}
	for i := range 20 {
		setRecovery(t, m, AIMDRecoveryConfig{Enabled: i%3 != 0, SuccessThreshold: 1 + i%3})
	}
	workers.Wait()
	if v := m.Metrics(); v.InFlight != 0 || v.Load.Waiting != 0 || m.View().Routes[0].Attempts != 400 {
		t.Fatal(v)
	}
}

// A new slot goes to the first waiter, even when the completing attempt
// still owns its old slot.
func TestAIMDRecoveryFIFO(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		setAIMD(t, m, AIMDConfig{Enabled: true})
		setRecovery(t, m, AIMDRecoveryConfig{Enabled: true, SuccessThreshold: 1})
		for range 4 {
			complete(t, m, "quotes", example, context.DeadlineExceeded)
		}
		started := make(chan int, 4)
		finish := make(chan struct{})
		release := make(chan struct{})
		defer func() {
			close(finish)
			close(release)
			synctest.Wait()
			if v := m.Metrics(); v.Load.Waiting != 0 || v.InFlight != 0 {
				t.Error(v)
			}
		}()
		for i := range 4 {
			go func() {
				err := m.Run(t.Context(), "quotes", example, Options{}, func(ctx context.Context) error {
					started <- i
					if i == 0 {
						<-finish
					} else {
						<-release
					}
					return nil
				})
				if err != nil {
					t.Error(err)
				}
			}()
			synctest.Wait()
		}
		checkLimit(t, m, 1, 1, 3)
		if <-started != 0 {
			t.Fatal("unexpected first admission")
		}
		finish <- struct{}{}
		synctest.Wait()
		checkLimit(t, m, 2, 2, 1)
		// The awakened goroutines may start in either scheduling order.
		if x, y := <-started, <-started; !(x == 1 && y == 2 || x == 2 && y == 1) {
			t.Fatal("FIFO", x, y)
		}
	})
}

func TestAIMDRecoveryReloadDuringProtection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		setAIMD(t, m, AIMDConfig{Enabled: true})
		setRecovery(t, m, AIMDRecoveryConfig{Enabled: true, SuccessThreshold: 1})
		overload := func() { complete(t, m, "quotes", example, context.DeadlineExceeded) }
		ok := func() { complete(t, m, "quotes", example, nil) }
		overload()
		ok()
		overload()
		checkLimit(t, m, 2, 0, 0)
		edit(t, m, func(c *Config) { c.RetryPerMinute++ })
		setRecovery(t, m, AIMDRecoveryConfig{Enabled: true, SuccessThreshold: 1})
		ok()
		checkLimit(t, m, 2, 0, 0)
		time.Sleep(time.Second)
		ok()
		checkLimit(t, m, 3, 0, 0)
		// A new hard ceiling clears the old recovery episode.
		edit(t, m, func(c *Config) { c.Parallel = 5 })
		ok()
		checkLimit(t, m, 3, 0, 0)
		setAIMD(t, m, AIMDConfig{})
		setAIMD(t, m, AIMDConfig{Enabled: true})
		checkLimit(t, m, 5, 0, 0)
		overload()
		ok()
		checkLimit(t, m, 3, 0, 0)
	})
}

func TestAIMDRecoveryIdleExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		setAIMD(t, m, AIMDConfig{Enabled: true})
		setRecovery(t, m, AIMDRecoveryConfig{Enabled: true, SuccessThreshold: 1, CooldownMS: 10000})
		setAdmission(t, m, AdmissionConfig{IdleTTLSeconds: 1})
		drop := func() { complete(t, m, "quotes", example, context.DeadlineExceeded) }
		ok := func() { complete(t, m, "quotes", example, nil) }
		drop()
		ok()
		drop()
		ok()
		checkLimit(t, m, 2, 0, 0)
		time.Sleep(time.Second)
		if v := m.Metrics(); v.Load.Evicted != 1 || v.Load.Destinations != 0 {
			t.Fatal(v)
		}
		drop()
		ok()
		checkLimit(t, m, 5, 0, 0)
	})
}
