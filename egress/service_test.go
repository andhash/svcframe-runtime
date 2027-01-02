// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

func setService(t testing.TB, m *Manager, rule ServiceBreakerConfig) {
	t.Helper()
	rev, _ := m.ServiceBreaker()
	if err := m.ApplyServiceBreaker(rev, rule); err != nil {
		t.Fatal(err)
	}
}

func circuit(t testing.TB, m *Manager, state string) ServiceCircuit {
	t.Helper()
	rows := m.ServiceCircuits()
	if len(rows) != 1 || rows[0].State != state {
		t.Fatalf("want one %s service circuit, got %+v", state, rows)
	}
	return rows[0]
}

// Use real Do calls for classification, and synthetic statuses under the
// virtual clock to control ordering without involving the OS network stack.
func serviceResponse(status int) func(context.Context) error {
	return func(ctx context.Context) error {
		a := ctx.Value(attemptKey{}).(*attempt)
		a.headers, a.status = true, status
		if status >= 300 {
			a.result = outcome{reason: fmt.Sprintf("http_%d", status), retry: true}
		}
		return nil
	}
}

func serviceCall(t testing.TB, m *Manager, status int) {
	t.Helper()
	if err := m.Run(t.Context(), "quotes", example, Options{}, serviceResponse(status)); err != nil {
		t.Fatal(err)
	}
}

func TestServiceBreakerCompatibility(t *testing.T) {
	m := fixture(t)
	setRecovery(t, m, AIMDRecoveryConfig{true, 2, 1000})
	rev, rule := m.ServiceBreaker()
	// Marshal exactly the previous wire shape, with a non-default extension.
	_, cfg := m.Configuration()
	legacy, err := json.Marshal(struct {
		Configuration
		Recovery AIMDRecoveryConfig `json:"aimd_recovery"`
	}{cfg, AIMDRecoveryConfig{true, 2, 1000}})
	if err != nil || rev != fmt.Sprintf("%x", sha256.Sum256(legacy)) || rule != (ServiceBreakerConfig{}) {
		t.Fatal(rev, string(legacy), rule, err)
	}
	for range 12 {
		serviceCall(t, m, 503)
	}
	if m.ServiceCircuits() != nil || m.Metrics().Open != 0 {
		t.Fatal("legacy behavior changed")
	}
	for _, bad := range []ServiceBreakerConfig{
		{JitterPercent: -1}, {JitterPercent: 51}, {FailureThreshold: -1}, {FailureThreshold: 10001}, {RecoveryThreshold: -1}, {RecoveryThreshold: 101},
		{CooldownMS: -1}, {CooldownMS: 100, MaxCooldownMS: 99}, {MaxCooldownMS: 86400001},
		{Window: FailureWindow{Size: 2, MinSamples: 3, FailurePercent: 50}},
	} {
		bad.Enabled = true
		if err := m.ApplyServiceBreaker(rev, bad); err == nil || err == ErrConflict {
			t.Fatal(bad, err)
		}
	}
	setService(t, m, ServiceBreakerConfig{Enabled: true})
	next, rule := m.ServiceBreaker()
	if next == rev || rule != (ServiceBreakerConfig{Enabled: true, FailureThreshold: 5, RecoveryThreshold: 1, CooldownMS: 1000, MaxCooldownMS: 30000}) {
		t.Fatal(next, rule)
	}
	if err := m.ApplyServiceBreaker(rev, ServiceBreakerConfig{}); err != ErrConflict {
		t.Fatal(err)
	}
	for range 4 {
		serviceCall(t, m, 500)
	}
	circuit(t, m, "closed")
	serviceCall(t, m, 599)
	circuit(t, m, "open")
	setService(t, m, ServiceBreakerConfig{})
	serviceCall(t, m, 503)
	if got, _ := m.ServiceBreaker(); got != rev || m.ServiceCircuits() != nil || m.View().Routes[0].Attempts != 18 {
		t.Fatal(got, m.View())
	}
}

func TestServiceBreakerHTTPAndRouteIsolation(t *testing.T) {
	m := fixture(t)
	edit(t, m, addPolicy)
	setAIMD(t, m, AIMDConfig{Enabled: true})
	setService(t, m, ServiceBreakerConfig{Enabled: true, FailureThreshold: 2})
	var status atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(int(status.Load())) }))
	defer srv.Close()
	call := func(name string, code int) {
		t.Helper()
		status.Store(int32(code))
		if err := m.Run(t.Context(), name, srv.URL+"/secret?key=private", Options{}, getFrom(srv)); err != nil {
			t.Fatal(err)
		}
	}
	call("quotes", 500)
	call("other", 204) // clean 2xx breaks the streak, even on a different source
	call("other", 502)
	for _, code := range []int{302, 400, 401, 404, 408, 429} {
		call("quotes", code)
	}
	if c := circuit(t, m, "closed"); c.Failures != 2 {
		t.Fatal(c)
	}
	call("quotes", 503) // accepted by the callback
	if err := m.Run(t.Context(), "other", srv.URL, Options{}, getFrom(srv)); err != ErrServiceOpen || errors.Is(err, ErrOpen) {
		t.Fatal(err)
	}
	if c := circuit(t, m, "open"); c.Failures != 3 || c.Rejected != 1 || c.LastStatus != 503 || c.Openings != 1 {
		t.Fatal(c)
	}
	if v := m.Metrics(); v.Closed != 2 || v.Open != 0 || v.Decreases != 3 {
		t.Fatal(v)
	}
	v := m.View()
	for _, r := range v.Routes {
		if r.Switches != 0 || r.State != "closed" {
			t.Fatal(r)
		}
	}
	if e := v.Events[len(v.Events)-1]; e.Reason != "service_open" || e.From != "" || e.To != "" {
		t.Fatal(e)
	}
	if err := m.Run(t.Context(), "quotes", example, Options{}, func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	rows := m.ServiceCircuits()
	raw, _ := json.Marshal(rows)
	if len(rows) != 2 || rows[0].Host >= rows[1].Host || strings.Contains(string(raw), "private") || strings.Contains(string(raw), "secret") {
		t.Fatal(string(raw))
	}
	rows[0].State = "changed"
	if m.ServiceCircuits()[0].State == "changed" {
		t.Fatal("mutable snapshot")
	}
}

func TestServiceBreakerRetryAfterAndStatusOptIn(t *testing.T) {
	for _, code := range []int{408, 429, 500, 503, 599} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			m := fixture(t)
			setService(t, m, ServiceBreakerConfig{Enabled: true, Include408: code == 408, Include429: code == 429, FailureThreshold: 1, CooldownMS: 10, MaxCooldownMS: 1500})
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				w.Header().Set("Retry-After", "2")
				w.WriteHeader(code)
			}))
			defer srv.Close()
			upstream := errors.New("upstream")
			started := time.Now()
			err := m.Run(t.Context(), "quotes", srv.URL, Options{ReplaySafe: true}, func(ctx context.Context) error {
				if err := getFrom(srv)(ctx); err != nil {
					return err
				}
				return upstream
			})
			if err != upstream || calls.Load() != 1 || time.Since(started) >= time.Second {
				t.Fatal(err, calls.Load(), time.Since(started))
			}
			if c := circuit(t, m, "open"); c.Until.Before(started.Add(1500*time.Millisecond)) || c.Until.After(time.Now().Add(1500*time.Millisecond)) {
				t.Fatal(c)
			}
			if v := m.Metrics(); v.RetryBudget.Spent != 0 || v.RetryBudget.Denied != 0 || v.Open != 0 || v.Closed != 1 {
				t.Fatal(v)
			}
		})
	}
}

func TestServiceBreakerWindowAndNeutralOutcomes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		setService(t, m, ServiceBreakerConfig{Enabled: true, FailureThreshold: 1, Window: FailureWindow{Size: 4, Seconds: 2, MinSamples: 4, FailurePercent: 50}})
		serviceCall(t, m, 500)
		time.Sleep(2 * time.Second) // expires
		serviceCall(t, m, 200)
		serviceCall(t, m, 503)
		serviceCall(t, m, 404)
		for _, e := range []error{nil, context.Canceled, context.DeadlineExceeded, errors.New("bad application data")} {
			if err := m.Run(t.Context(), "quotes", example, Options{}, func(ctx context.Context) error {
				if e != nil {
					_ = serviceResponse(200)(ctx)
					BodyError(ctx, e)
				}
				return e
			}); err != e {
				t.Fatal(err)
			}
		}
		serviceCall(t, m, 500)
		circuit(t, m, "closed")
		serviceCall(t, m, 200) // a success completes the minimum sample
		if c := circuit(t, m, "open"); c.Failures != 3 || c.LastStatus != 500 {
			t.Fatal(c)
		}
		time.Sleep(time.Second)
		serviceCall(t, m, 200)
		serviceCall(t, m, 502)
		circuit(t, m, "closed")
		if err := m.Run(t.Context(), "quotes", example, Options{}, func(ctx context.Context) error {
			BodyError(ctx, syscall.ECONNRESET)
			return syscall.ECONNRESET
		}); err != syscall.ECONNRESET {
			t.Fatal(err)
		}
		if m.Metrics().Open != 1 || circuit(t, m, "closed").Failures != 4 {
			t.Fatal(m.View())
		}
	})
}

func TestServiceBreakerProbesAndCooldown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		setService(t, m, ServiceBreakerConfig{Enabled: true, FailureThreshold: 1, RecoveryThreshold: 2, CooldownMS: 100, MaxCooldownMS: 300})
		serviceCall(t, m, 503)
		denied := func() {
			t.Helper()
			if err := m.Run(t.Context(), "quotes", example, Options{}, serviceResponse(200)); err != ErrServiceOpen {
				t.Fatal(err)
			}
		}
		for _, delay := range []int{100, 200, 300, 300} {
			d := time.Duration(delay) * time.Millisecond
			if left := time.Until(circuit(t, m, "open").Until); left != d {
				t.Fatal(left, d)
			}
			time.Sleep(d - time.Nanosecond)
			denied()
			time.Sleep(time.Nanosecond)
			serviceCall(t, m, 503)
		}
		time.Sleep(300 * time.Millisecond)
		started, done := make(chan struct{}), make(chan error, 1)
		release := make(chan struct{})
		go func() {
			_, err := RunHedged(t.Context(), m, "quotes", example, Options{ReplaySafe: true}, time.Millisecond, func(ctx context.Context) (int, error) {
				close(started)
				<-release
				return 1, serviceResponse(200)(ctx)
			})
			done <- err
		}()
		<-started
		time.Sleep(2 * time.Millisecond)
		edit(t, m, addPolicy)
		if !circuit(t, m, "half_open").Probing {
			t.Fatal("lost probe")
		}
		var group sync.WaitGroup
		for range 32 {
			group.Go(func() {
				if err := m.Run(t.Context(), "other", example, Options{}, serviceResponse(500)); err != ErrServiceOpen {
					t.Error(err)
				}
			})
		}
		group.Wait()
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if c := circuit(t, m, "half_open"); c.Probing || c.Rejected != 36 || c.Probes != 5 || m.HedgeStats().Started != 0 {
			t.Fatal(c, m.Metrics())
		}
		serviceCall(t, m, 200)
		if c := circuit(t, m, "closed"); !c.Until.IsZero() || c.Probes != 6 || c.Openings != 5 {
			t.Fatal(c)
		}
		v := m.View()
		if e := v.Events[len(v.Events)-1]; e.Reason != "service_recovered" || e.Duration != 1202 {
			t.Fatal(e)
		}
		serviceCall(t, m, 500)
		if left := time.Until(circuit(t, m, "open").Until); left != 100*time.Millisecond {
			t.Fatal(left)
		}
	})
}

func TestServiceBreakerInterruptsWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		edit(t, m, func(c *Config) { c.Parallel = 2 })
		setService(t, m, ServiceBreakerConfig{Enabled: true, FailureThreshold: 2})
		upstream := errors.New("HTTP 503")
		retry := make(chan error, 1)
		begin := time.Now()
		go func() {
			retry <- m.Run(t.Context(), "quotes", example, Options{ReplaySafe: true}, func(ctx context.Context) error {
				_ = serviceResponse(503)(ctx)
				ctx.Value(attemptKey{}).(*attempt).result.delay = 3 * time.Second
				return upstream
			})
		}()
		synctest.Wait()
		if c := circuit(t, m, "closed"); c.Failures != 1 {
			t.Fatal(c)
		}
		// Pin one host slot and occupy another with an application slot wait.
		slots := make(chan struct{}, 1)
		slots <- struct{}{}
		results := make(chan error, 4)
		blocked := func(opt Options) {
			results <- m.Run(t.Context(), "quotes", example, opt, func(context.Context) error {
				return errors.New("unexpected callback")
			})
		}
		if err := m.Run(t.Context(), "quotes", example, Options{}, func(ctx context.Context) error {
			go blocked(Options{Slots: slots})
			synctest.Wait()
			for range 3 {
				go blocked(Options{})
			}
			synctest.Wait()
			if v := m.Metrics(); v.Load.Waiting != 3 || v.InFlight != 2 {
				t.Fatal(v)
			}
			return serviceResponse(503)(ctx)
		}); err != nil {
			t.Fatal(err)
		}
		for range 4 {
			if err := <-results; err != ErrServiceOpen {
				t.Fatal(err)
			}
		}
		if err := <-retry; err != upstream {
			t.Fatal(err)
		}
		if time.Since(begin) != 0 || len(slots) != 1 {
			t.Fatal("unexpected delay or slot theft", time.Since(begin))
		}
		v := m.Metrics()
		if v.InFlight != 0 || v.Load.Waiting != 0 || v.Load.TimedOut != 0 || v.Load.Rejected != 0 || v.RetryBudget.Spent != 0 || v.RetryBudget.Denied != 0 || circuit(t, m, "open").Rejected != 4 {
			t.Fatal(v)
		}
	})
}

func TestServiceBreakerRejectedRetryPreservesCredit(t *testing.T) {
	for _, relative := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			m := fixture(t)
			setService(t, m, ServiceBreakerConfig{Enabled: true, FailureThreshold: 1})
			if relative {
				setBudgets(t, m, RelativeBudgets{Retry: &RelativeBudget{Percent: 100}, Hedge: &RelativeBudget{Percent: 100}})
			}
			slots := make(chan struct{}, 1)
			done := make(chan error, 1)
			upstream := errors.New("transient")
			go func() {
				done <- m.Run(t.Context(), "quotes", example, Options{Slots: slots, ReplaySafe: true}, func(ctx context.Context) error {
					Retry(ctx)
					return upstream
				})
			}()
			synctest.Wait()
			slots <- struct{}{}
			time.Sleep(200 * time.Millisecond) // retry is now waiting for Slots
			if m.Metrics().InFlight != 1 {
				t.Fatal(m.Metrics())
			}
			serviceCall(t, m, 502)
			if err := <-done; err != upstream {
				t.Fatal(err)
			}
			before := m.Metrics()
			if before.RetryBudget.Spent != 0 || before.InFlight != 0 || len(slots) != 1 {
				t.Fatal(before)
			}
			_, err := RunHedged(t.Context(), m, "quotes", example, Options{ReplaySafe: true}, time.Millisecond, func(context.Context) (int, error) { return 1, nil })
			after := m.Metrics()
			if err != ErrServiceOpen || before != after {
				t.Fatal(err, before, after)
			}
		})
	}
}

func TestServiceBreakerCanceledAndStaleResults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		setService(t, m, ServiceBreakerConfig{Enabled: true, FailureThreshold: 1})
		run := func(ctx context.Context, fn func(context.Context) error) error {
			return m.Run(ctx, "quotes", example, Options{}, fn)
		}
		ctx, cancel := context.WithCancel(t.Context())
		if err := run(ctx, func(ctx context.Context) error { cancel(); return serviceResponse(503)(ctx) }); err != context.Canceled {
			t.Fatal(err)
		}
		if c := circuit(t, m, "closed"); c.Failures != 0 {
			t.Fatal(c)
		}
		hold := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- run(t.Context(), func(ctx context.Context) error { <-hold; return serviceResponse(200)(ctx) })
		}()
		synctest.Wait()
		serviceCall(t, m, 503)
		time.Sleep(time.Second)
		if err := run(t.Context(), func(ctx context.Context) error {
			close(hold)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if !circuit(t, m, "half_open").Probing {
				t.Fatal("stale completion released probe")
			}
			return serviceResponse(404)(ctx)
		}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel = context.WithCancel(t.Context())
		if err := run(ctx, func(ctx context.Context) error { cancel(); return serviceResponse(200)(ctx) }); err != context.Canceled {
			t.Fatal(err)
		}
		func() {
			defer func() {
				if recover() != "probe panic" {
					t.Fatal("wrong panic")
				}
			}()
			_ = run(t.Context(), func(context.Context) error { panic("probe panic") })
		}()
		if circuit(t, m, "half_open").Probing || m.Metrics().InFlight != 0 {
			t.Fatal(m.Metrics())
		}
		serviceCall(t, m, 200)
		circuit(t, m, "closed")
		if err := run(t.Context(), func(ctx context.Context) error {
			setService(t, m, ServiceBreakerConfig{})
			setService(t, m, ServiceBreakerConfig{Enabled: true, FailureThreshold: 1})
			return serviceResponse(503)(ctx)
		}); err != nil {
			t.Fatal(err)
		}
		if c := circuit(t, m, "closed"); c.Failures != 0 {
			t.Fatal(c)
		}
	})
}

func TestServiceBreakerHedgeIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		setService(t, m, ServiceBreakerConfig{Enabled: true, FailureThreshold: 1})
		var calls atomic.Int32
		start := func(fn func(context.Context) (int, error)) (int, error) {
			return RunHedged(t.Context(), m, "quotes", example, Options{ReplaySafe: true}, 10*time.Millisecond, fn)
		}
		v, err := start(func(ctx context.Context) (int, error) {
			if calls.Add(1) == 1 {
				<-ctx.Done()
				return 0, serviceResponse(503)(ctx)
			}
			return 42, serviceResponse(200)(ctx)
		})
		if err != nil || v != 42 || circuit(t, m, "closed").Failures != 0 {
			t.Fatal(v, err)
		}
		_, err = start(func(ctx context.Context) (int, error) {
			calls.Add(1)
			serviceCall(t, m, 503)
			time.Sleep(20 * time.Millisecond)
			return 1, serviceResponse(200)(ctx)
		})
		if err != nil || calls.Load() != 3 || m.HedgeStats().Started != 1 || circuit(t, m, "open").Failures != 1 {
			t.Fatal(err, calls.Load(), m.Metrics())
		}
	})
}

func TestServiceBreakerPreservesCooldownUntilTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		setAdmission(t, m, AdmissionConfig{IdleTTLSeconds: 1})
		setService(t, m, ServiceBreakerConfig{Enabled: true, FailureThreshold: 1, CooldownMS: 3000})
		serviceCall(t, m, 503)
		before := circuit(t, m, "open")
		time.Sleep(2 * time.Second)
		edit(t, m, addPolicy)
		if c := circuit(t, m, "open"); c != before {
			t.Fatal(before, c)
		}
		time.Sleep(time.Second)
		if len(m.ServiceCircuits()) != 0 || m.AdmissionStats().Evicted != 1 {
			t.Fatal(m.AdmissionStats())
		}
		serviceCall(t, m, 200)
		if c := circuit(t, m, "closed"); c.Openings != 0 {
			t.Fatal(c)
		}
	})
}

func TestServiceBreakerConcurrentReload(t *testing.T) {
	m := fixture(t)
	const workers = 8
	const perWorker = 32
	setService(t, m, ServiceBreakerConfig{Enabled: true, FailureThreshold: workers * perWorker})
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range workers {
		wg.Go(func() {
			<-start
			for range perWorker {
				if err := m.Run(t.Context(), "quotes", example, Options{}, serviceResponse(502)); err != nil {
					t.Error(err)
					return
				}
				m.ServiceCircuits()
			}
		})
	}
	close(start)
	for range 8 {
		edit(t, m, func(c *Config) { c.Parallel++ })
	}
	wg.Wait()
	if c := circuit(t, m, "open"); c.Failures != workers*perWorker || c.Openings != 1 || m.Metrics().Open != 0 {
		t.Fatal(c, m.Metrics())
	}
}

func TestServiceBreakerProbeKeepsFullFailoverDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		setService(t, m, ServiceBreakerConfig{Enabled: true, FailureThreshold: 1})
		serviceCall(t, m, 503)
		time.Sleep(time.Second)
		// Failover normally reserves half of this policy's 8 s for a
		// backup. A service probe has no backup. Five seconds must fit.
		calls := 0
		err := m.Run(t.Context(), "quotes", example, Options{ReplaySafe: true}, func(ctx context.Context) error {
			calls++
			time.Sleep(5 * time.Second)
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return serviceResponse(200)(ctx)
		})
		if err != nil || calls != 1 || circuit(t, m, "closed").Probes != 1 {
			t.Fatal(err, calls)
		}
		serviceCall(t, m, 502)
		time.Sleep(time.Second)
		upstream := errors.New("HTTP 503")
		err = m.Run(t.Context(), "quotes", example, Options{ReplaySafe: true}, func(ctx context.Context) error {
			calls++
			_ = serviceResponse(503)(ctx)
			return upstream
		})
		if err != upstream || calls != 2 || m.Metrics().RetryBudget.Spent != 0 || circuit(t, m, "open").Probes != 2 {
			t.Fatal(err, calls, m.Metrics())
		}
	})
}

func TestServiceBreakerJitterHonorsRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		setService(t, m, ServiceBreakerConfig{Enabled: true, FailureThreshold: 1, CooldownMS: 100, MaxCooldownMS: 1000, JitterPercent: 50})
		for _, nominal := range []time.Duration{100, 200, 400, 800, 1000, 1000} {
			serviceCall(t, m, 503)
			pause := time.Until(circuit(t, m, "open").Until)
			nominal *= time.Millisecond
			if pause < nominal/2 || pause > nominal {
				t.Fatal(pause, nominal)
			}
			time.Sleep(pause)
		}
		serviceCall(t, m, 200)
		for _, after := range []time.Duration{700 * time.Millisecond, 3 * time.Second} {
			err := m.Run(t.Context(), "quotes", example, Options{}, func(ctx context.Context) error {
				_ = serviceResponse(503)(ctx)
				ctx.Value(attemptKey{}).(*attempt).result.delay = after
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			pause := time.Until(circuit(t, m, "open").Until)
			if pause != min(after, time.Second) {
				t.Fatal(after, pause)
			}
			time.Sleep(pause)
		}
	})
}
