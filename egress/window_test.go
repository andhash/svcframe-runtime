// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

func windowManager(t *testing.T, w FailureWindow) *Manager {
	t.Helper()
	m := fixture(t)
	rev, s := m.Settings()
	s.Policies["peer"] = Policy{Mode: "system", Breaker: Breaker{2, 2, 1, 1}}
	s.FailureWindows["peer"] = w
	if err := m.ApplySettings(rev, s); err != nil {
		t.Fatal(err)
	}
	return m
}

// Exercise the normal error classifier and route admission through Run.
func complete(t *testing.T, m *Manager, policy, url string, result error) {
	t.Helper()
	err := m.Run(t.Context(), policy, url, Options{}, func(ctx context.Context) error {
		if result != nil {
			BodyError(ctx, result)
		}
		return result
	})
	if err != result {
		t.Fatalf("%s: got %v, want %v", policy, err, result)
	}
}

func TestFailureWindowThreshold(t *testing.T) {
	for _, tc := range []struct {
		name   string
		window FailureWindow
		series string
		open   bool
	}{
		{"warm up despite consecutive failures", FailureWindow{Size: 5, MinSamples: 4, FailurePercent: 50}, "FFS", false},
		{"at threshold", FailureWindow{Size: 5, MinSamples: 4, FailurePercent: 50}, "SFSF", true},
		{"minimum reached by success", FailureWindow{Size: 5, MinSamples: 4, FailurePercent: 50}, "FFSS", true},
		{"no rounded percentage", FailureWindow{Size: 3, MinSamples: 3, FailurePercent: 67}, "FSF", false},
		{"evict oldest failure", FailureWindow{Size: 3, MinSamples: 3, FailurePercent: 50}, "FSSF", false},
		{"wrap and evict success", FailureWindow{Size: 3, MinSamples: 3, FailurePercent: 50}, "FSSFSF", true},
		{"one sample", FailureWindow{Size: 1, MinSamples: 1, FailurePercent: 100}, "SSF", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := windowManager(t, tc.window)
			for _, step := range tc.series {
				var err error
				if step == 'F' {
					err = syscall.ECONNRESET
				}
				complete(t, m, "peer", example, err)
			}
			v := m.View()
			if len(v.Routes) != 1 || (v.Routes[0].State == "open") != tc.open || int(v.Routes[0].Attempts) != len(tc.series) {
				t.Fatalf("after %s: %+v", tc.series, v.Routes)
			}
			if tc.open {
				if v.Events[len(v.Events)-1].Reason != "open_failure_rate" {
					t.Fatal(v.Events)
				}
				if err := m.Run(t.Context(), "peer", example, Options{}, func(context.Context) error { return nil }); !errors.Is(err, ErrOpen) {
					t.Fatalf("open circuit returned %v", err)
				}
			}
		})
	}
}

func TestFailureWindowExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := windowManager(t, FailureWindow{Size: 4, Seconds: 30, MinSamples: 2, FailurePercent: 100})
		fail := func() { complete(t, m, "peer", example, syscall.ECONNRESET) }
		fail()
		time.Sleep(30 * time.Second)
		fail()
		if r := m.View().Routes[0]; r.State != "closed" {
			t.Fatalf("counted an expired failure: %+v", r)
		}
		time.Sleep(30*time.Second - time.Nanosecond)
		fail()
		if r := m.View().Routes[0]; r.State != "open" {
			t.Fatalf("discarded an eligible failure: %+v", r)
		}
	})
}

func TestFailureWindowExcludesNeutralOutcomes(t *testing.T) {
	m := windowManager(t, FailureWindow{Size: 2, MinSamples: 2, FailurePercent: 100})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/unavailable" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()
	complete(t, m, "peer", srv.URL, syscall.ECONNRESET)
	complete(t, m, "peer", srv.URL, context.Canceled)
	complete(t, m, "peer", srv.URL, errors.New("invalid data"))
	for _, path := range []string{"/busy", "/unavailable"} {
		err := m.Run(t.Context(), "peer", srv.URL, Options{}, func(ctx context.Context) error {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+path, nil)
			if err != nil {
				return err
			}
			resp, err := Do(srv.Client(), req)
			if err != nil {
				return err
			}
			return resp.Body.Close()
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	complete(t, m, "peer", srv.URL, syscall.ECONNREFUSED)
	if r := m.View().Routes[0]; r.State != "open" || r.LastError != "connection" {
		t.Fatalf("neutral outcomes displaced a failure: %+v", r)
	}
}

func TestFailureWindowRecoveryAndStaleResults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := windowManager(t, FailureWindow{Size: 4, MinSamples: 2, FailurePercent: 50})
		fail := func() { complete(t, m, "peer", example, syscall.ECONNRESET) }
		ok := func() { complete(t, m, "peer", example, nil) }
		state := func(want string) {
			t.Helper()
			if r := m.View().Routes[0]; r.State != want {
				t.Fatalf("want %s, got %+v", want, r)
			}
		}
		// Hold a completion across an entire open/recovery cycle.
		err := m.Run(t.Context(), "peer", example, Options{}, func(ctx context.Context) error {
			ok()
			fail()
			state("open")
			time.Sleep(time.Second)
			fail() // failed half-open probe reopens immediately
			state("open")
			time.Sleep(time.Second)
			ok()
			state("half_open")
			time.Sleep(time.Second)
			ok()
			state("closed")
			BodyError(ctx, syscall.ECONNRESET)
			return syscall.ECONNRESET
		})
		if err != syscall.ECONNRESET {
			t.Fatal(err)
		}
		fail()
		state("closed") // neither probes nor stale results seed the next window
		fail()
		state("open")
	})
}

func TestFailureWindowIsolationAndReload(t *testing.T) {
	w := FailureWindow{Size: 2, MinSamples: 2, FailurePercent: 100}
	m := windowManager(t, w)
	rev, s := m.Settings()
	s.Policies["other"] = s.Policies["peer"]
	s.FailureWindows["other"] = w
	if err := m.ApplySettings(rev, s); err != nil {
		t.Fatal(err)
	}
	complete(t, m, "other", example, syscall.ECONNRESET)
	complete(t, m, "peer", "https://another.test", syscall.ECONNRESET)
	complete(t, m, "peer", example, syscall.ECONNRESET)
	edit(t, m, func(c *Config) { c.Parallel++ })
	complete(t, m, "peer", example, syscall.ECONNRESET)
	// The sample is per policy, while the open circuit protects all users.
	if err := m.Run(t.Context(), "other", example, Options{}, func(context.Context) error { return nil }); err != ErrOpen {
		t.Fatalf("lost shared circuit or window on Apply: %v", err)
	}
	complete(t, m, "peer", "https://another.test", nil)
}

func TestFailureWindowFailover(t *testing.T) {
	m := fixture(t)
	rev, s := m.Settings()
	s.FailureWindows["quotes"] = FailureWindow{Size: 2, MinSamples: 2, FailurePercent: 100}
	if err := m.ApplySettings(rev, s); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		err := m.Run(t.Context(), "quotes", example, Options{ReplaySafe: true}, func(ctx context.Context) error {
			if ctx.Value(attemptKey{}).(*attempt).addr == "127.0.0.1" {
				BodyError(ctx, syscall.ECONNRESET)
				return syscall.ECONNRESET
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	routes := m.View().Routes
	if len(routes) != 2 || routes[0].State != "open" || routes[0].Attempts != 2 || routes[1].State != "closed" || routes[1].Success != 2 {
		t.Fatalf("primary and backup must have independent histories: %+v", routes)
	}
}
