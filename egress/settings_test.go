// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"syscall"
	"testing"
)

func TestLegacyBreakerCompatibility(t *testing.T) {
	// Keep positional literals from v0.1.7 compiling as well as keyed ones.
	p := Policy{"system", nil, 8000, 2000, 1, Breaker{2, 2, 30, 1800}}
	c := Config{true, map[string]Address{}, map[string]Policy{"peer": p}, 60, 8}
	const legacy = `{"enabled":true,"addresses":{},"policies":{"peer":{"mode":"system","addresses":null,"deadline_ms":8000,"connect_timeout_ms":2000,"max_attempts":1,"circuit_breaker":{"failure_threshold":2,"recovery_threshold":2,"cooldown_seconds":30,"max_cooldown_seconds":1800}}},"retries_per_minute":60,"max_parallel_per_host":8}`
	m := fixture(t)
	if err := m.Apply(m.View().Revision, c); err != nil {
		t.Fatal(err)
	}
	rev, s := m.Settings()
	b, err := json.Marshal(s)
	if err != nil || string(b) != legacy || rev != fmt.Sprintf("%x", sha256.Sum256([]byte(legacy))) {
		t.Fatalf("changed legacy format or revision: %s %s %v", b, rev, err)
	}
	for _, e := range []error{syscall.ECONNRESET, nil, syscall.ECONNRESET, syscall.ECONNRESET} {
		complete(t, m, "peer", example, e)
	}
	v := m.View()
	if v.Routes[0].State != "open" || v.Events[len(v.Events)-1].Reason != "open_connection" {
		t.Fatalf("legacy threshold: %+v", v)
	}
}

func TestFailureWindowValidation(t *testing.T) {
	m := fixture(t)
	rev, s := m.Settings()
	for _, w := range []FailureWindow{
		{}, {0, 0, 1, 1}, {1025, 0, 1, 1}, {1, -1, 1, 1}, {1, 86401, 1, 1},
		{3, 0, 0, 1}, {3, 0, 4, 1}, {3, 0, 1, 0}, {3, 0, 1, 101},
	} {
		s.FailureWindows["quotes"] = w
		if err := m.ApplySettings(rev, s); err == nil || errors.Is(err, ErrConflict) {
			t.Fatalf("invalid %+v: %v", w, err)
		}
	}
	delete(s.FailureWindows, "quotes")
	valid := FailureWindow{Size: 1024, Seconds: 86400, MinSamples: 1024, FailurePercent: 100}
	s.FailureWindows["missing"] = valid
	if err := m.ApplySettings(rev, s); err == nil {
		t.Fatal("unknown policy accepted")
	}
	delete(s.FailureWindows, "missing")
	s.FailureWindows["quotes"] = valid
	if err := m.ApplySettings(rev, s); err != nil {
		t.Fatal(err)
	}
	delete(s.FailureWindows, "quotes")
	if err := m.ApplySettings(rev, s); err != ErrConflict {
		t.Fatal("window-only change did not invalidate revision", err)
	}
	next, got := m.Settings()
	if got.FailureWindows["quotes"] != valid {
		t.Fatal("mutable input retained")
	}
	delete(got.FailureWindows, "quotes")
	if _, again := m.Settings(); again.FailureWindows["quotes"] != valid {
		t.Fatal("snapshot aliases live windows")
	}
	if err := m.ApplySettings(next, got); err != nil {
		t.Fatal(err)
	}
	if r, _ := m.Settings(); r != rev {
		t.Fatal("disabling window did not restore original revision")
	}
}

func TestFailureWindowReconfiguration(t *testing.T) {
	m := windowManager(t, FailureWindow{Size: 2, MinSamples: 2, FailurePercent: 100})
	fail := func() { complete(t, m, "peer", example, syscall.ECONNRESET) }
	fail()
	rev, s := m.Settings()
	s.FailureWindows["peer"] = FailureWindow{Size: 5, MinSamples: 2, FailurePercent: 100}
	if err := m.ApplySettings(rev, s); err != nil {
		t.Fatal(err)
	}
	fail()
	if r := m.View().Routes[0]; r.Attempts != 2 || r.State != "closed" {
		t.Fatalf("new rule inherited old sample or reset counters: %+v", r)
	}
	fail()
	before := m.View().Routes[0]
	if before.State != "open" {
		t.Fatal(before)
	}
	rev, s = m.Settings()
	delete(s.FailureWindows, "peer")
	if err := m.ApplySettings(rev, s); err != nil {
		t.Fatal(err)
	}
	if r := m.View().Routes[0]; r != before {
		t.Fatal("removing window interrupted cooldown")
	}
}

func TestFailureWindowConcurrentReload(t *testing.T) {
	const workers = 8
	const calls = 32
	m := windowManager(t, FailureWindow{Size: workers * calls, MinSamples: workers * calls, FailurePercent: 50})
	start := make(chan struct{})
	var group sync.WaitGroup
	for range workers {
		group.Go(func() {
			<-start
			for i := range calls {
				err := m.Run(t.Context(), "peer", example, Options{}, func(ctx context.Context) error {
					if i%2 == 0 {
						BodyError(ctx, syscall.ECONNRESET)
						return syscall.ECONNRESET
					}
					return nil
				})
				if err != nil && err != syscall.ECONNRESET {
					t.Error(err)
					return
				}
			}
		})
	}
	close(start)
	for range 8 {
		edit(t, m, func(c *Config) { c.Parallel++ })
	}
	group.Wait()
	r := m.View().Routes[0]
	if r.State != "open" || r.Attempts != workers*calls || r.Success != workers*calls/2 {
		t.Fatalf("lost window samples on reload: %+v", r)
	}
	edit(t, m, func(c *Config) { delete(c.Policies, "peer") })
	if _, s := m.Settings(); len(s.FailureWindows) != 0 {
		t.Fatal("window survived removed policy")
	}
}
