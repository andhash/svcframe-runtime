// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func fixture(t *testing.T) *Manager {
	t.Helper()
	m, err := Open("", nil)
	if err != nil {
		t.Fatal(err)
	}
	c := Config{Enabled: true, Addresses: map[string]Address{"a": {"127.0.0.1", true}, "b": {"::1", true}}, Policies: map[string]Policy{
		"quotes": {Mode: "failover", Addresses: []string{"a", "b"}, Breaker: Breaker{1, 1, 1, 2}},
	}}
	if err = m.Apply(m.View().Revision, c); err != nil {
		t.Fatal(err)
	}
	return m
}

const example = "https://example.test/secret?key=private"

func TestRouteRecovery(t *testing.T) {
	m := fixture(t)
	run := func(f func(context.Context) error) error {
		return m.Run(t.Context(), "quotes", example, Options{ReplaySafe: true}, f)
	}
	good := func(context.Context) error { return nil }
	if err := run(good); err != nil {
		t.Fatal(err)
	}
	calls := 0
	if err := run(func(ctx context.Context) error {
		calls++
		if calls == 1 {
			BodyError(ctx, syscall.ECONNRESET)
			return syscall.ECONNRESET
		}
		return nil
	}); err != nil || calls != 2 {
		t.Fatal(err, calls)
	}
	v := m.View()
	if v.Routes[0].State != "open" || v.Active[0].Address != "::1" || v.Routes[1].Switches != 1 {
		t.Fatal(v)
	}
	// Expire the cooldown, then hold the first probe while 100 requests run.
	g := m.current.Load()
	g.hosts["example.test:443"].routes["127.0.0.1"].Until = time.Now().Add(-time.Second)
	var probes atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	probe := func(ctx context.Context) error {
		if ctx.Value(attemptKey{}).(*attempt).addr == "127.0.0.1" {
			if probes.Add(1) == 1 {
				close(entered)
				<-release
			}
		}
		return nil
	}
	done := make(chan error, 1)
	go func() { done <- run(probe) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("probe missing")
	}
	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() {
			if err := run(probe); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	close(release)
	if err := <-done; err != nil || probes.Load() != 1 || m.View().Routes[0].State != "closed" {
		t.Fatal(err, probes.Load(), m.View())
	}
}
func TestBoundClientAndThrottle(t *testing.T) {
	m := fixture(t)
	var n atomic.Int32
	remote := make(chan string, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		remote <- r.RemoteAddr
		if n.Add(1) == 2 {
			w.Header().Set("Retry-After", "30")
			w.WriteHeader(429)
		}
	}))
	defer srv.Close()
	call := func(ctx context.Context) error {
		req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL, nil)
		res, err := Do(srv.Client(), req)
		if err != nil {
			return err
		}
		defer res.Body.Close()
		if res.StatusCode != 200 {
			return errors.New("throttled")
		}
		return nil
	}
	if err := m.Run(t.Context(), "quotes", srv.URL, Options{ReplaySafe: true}, call); err != nil {
		t.Fatal(err)
	}
	if err := m.Run(t.Context(), "quotes", srv.URL, Options{ReplaySafe: true}, call); err == nil {
		t.Fatal("missing error")
	}
	if n.Load() != 2 || <-remote != <-remote || m.View().Routes[0].State != "closed" {
		t.Fatal("lost reuse or retried throttle")
	}
}
func TestBudgetsAndUnsafeCall(t *testing.T) {
	for _, safe := range []bool{false, true} {
		m := fixture(t)
		fn := func(ctx context.Context) error { BodyError(ctx, syscall.ENETUNREACH); return syscall.ENETUNREACH }
		if err := m.Run(t.Context(), "quotes", example, Options{ReplaySafe: safe}, fn); !errors.Is(err, syscall.ENETUNREACH) {
			t.Fatal(err)
		}
		if (len(m.View().Routes) == 2) != safe {
			t.Fatal("wrong replay decision")
		}
		if safe && m.Run(t.Context(), "quotes", example, Options{ReplaySafe: true}, fn) != ErrOpen {
			t.Fatal("open circuit ignored")
		}
	}
	m := fixture(t)
	v := m.View()
	v.Config.RetryPerMinute = 1
	if err := m.Apply(v.Revision, v.Config); err != nil {
		t.Fatal(err)
	}
	for _, host := range []string{"https://one", "https://two"} {
		_ = m.Run(t.Context(), "quotes", host, Options{ReplaySafe: true}, func(ctx context.Context) error { BodyError(ctx, syscall.ECONNRESET); return syscall.ECONNRESET })
	}
	if m.View().Suppressed != 1 {
		t.Fatal(m.View())
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	slots := make(chan struct{})
	if err := m.Run(ctx, "quotes", example, Options{Slots: slots}, func(context.Context) error { panic("deadline ignored") }); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}
func TestAtomicEdit(t *testing.T) {
	file := filepath.Join(t.TempDir(), "egress.json")
	m, _ := Open(file, func() []string { return []string{"quotes"} })
	before := m.View()
	if err := m.Apply(before.Revision, fixture(t).View().Config); err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(before.Revision, Config{}); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	current := m.View()
	if err := m.Apply(current.Revision, Config{}); !errors.Is(err, ErrInUse) {
		t.Fatal(err)
	}
	current.Config.Addresses["a"] = Address{IP: "192.0.2.3", Enabled: true}
	if err := m.Apply(current.Revision, current.Config); err == nil {
		t.Fatal("nonlocal address accepted")
	}
	reopened, err := Open(file, nil)
	if err != nil || reopened.View().Revision != current.Revision || !reopened.Has("quotes") {
		t.Fatal(err)
	}
}

// A connected but silent HTTP peer must leave time for a second route.
func TestSilentPeer(t *testing.T) {
	m := fixture(t)
	v := m.View()
	p := v.Config.Policies["quotes"]
	p.Deadline, p.Connect = 600, 100
	v.Config.Policies["quotes"] = p
	if err := m.Apply(v.Revision, v.Config); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer srv.Close()
	err := m.Run(t.Context(), "quotes", srv.URL, Options{ReplaySafe: true}, func(ctx context.Context) error {
		if ctx.Value(attemptKey{}).(*attempt).addr == "::1" {
			return ctx.Err()
		}
		req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL, nil)
		_, err := Do(srv.Client(), req)
		return err
	})
	v = m.View()
	if err != nil || len(v.Active) != 1 || v.Active[0].Address != "::1" || v.Routes[1].Switches != 1 || v.Routes[0].LastError != "response_timeout" {
		t.Fatal(err, v)
	}
}
