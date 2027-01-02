// SPDX-License-Identifier: Apache-2.0

package egress_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/andhash/svcframe-runtime/egress"
)

// Reject excess work immediately when all application slots are occupied.
func ExampleManager_ApplyAdmission() {
	m, err := egress.Open("", nil)
	if err != nil {
		panic(err)
	}
	v := m.View()
	v.Config.Enabled = true
	v.Config.Policies["catalog"] = egress.Policy{Mode: "system"}
	if err := m.Apply(v.Revision, v.Config); err != nil {
		panic(err)
	}
	rev, a := m.Admission()
	a.ShedWhenBusy = true
	a.IdleTTLSeconds = 300
	if err := m.ApplyAdmission(rev, a); err != nil {
		panic(err)
	}
	slots := make(chan struct{}, 1)
	slots <- struct{}{} // another operation owns the only slot
	err = m.Run(context.Background(), "catalog", "https://catalog.example",
		egress.Options{Slots: slots}, func(context.Context) error { return nil })
	fmt.Println(errors.Is(err, egress.ErrOverloaded), m.AdmissionStats().Rejected)
	// Output: true 1
}

// Allow one sequential retry per two original attempts, with at most
// one retry in reserve. The first operation earns half a retry. The
// second earns the rest and can retry its temporary error.
func ExampleManager_ApplyRelativeBudgets() {
	m, err := egress.Open("", nil)
	if err != nil {
		panic(err)
	}
	rev, c := m.Configuration()
	c.Enabled = true
	c.Policies["catalog"] = egress.Policy{Mode: "system", Attempts: 2}
	if err = m.ApplyConfiguration(rev, c); err != nil {
		panic(err)
	}
	rev, b := m.RelativeBudgets()
	b.Retry = &egress.RelativeBudget{Percent: 50, Burst: 1}
	b.Hedge = &egress.RelativeBudget{Percent: 5, Burst: 2}
	if err = m.ApplyRelativeBudgets(rev, b); err != nil {
		panic(err)
	}
	for range 2 {
		attempts := 0
		err := m.Run(context.Background(), "catalog", "https://catalog.example", egress.Options{ReplaySafe: true}, func(ctx context.Context) error {
			attempts++
			if attempts == 1 {
				egress.Retry(ctx)
				return errors.New("temporary")
			}
			return nil
		})
		fmt.Println(attempts, err)
	}
	// Output:
	// 1 temporary
	// 2 <nil>
}

// A read-only GET can start a second request if the first is slow.
// The test server stalls the first request until the winner cancels it.
func ExampleRunHedged() {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			<-r.Context().Done()
			return
		}
		fmt.Fprint(w, "in stock")
	}))
	defer srv.Close()

	m, err := egress.Open("", nil)
	if err != nil {
		panic(err)
	}
	rev, c := m.Configuration()
	c.Enabled = true
	c.Policies["catalog"] = egress.Policy{Mode: "system", Attempts: 2}
	if err := m.ApplyConfiguration(rev, c); err != nil {
		panic(err)
	}

	read := func(ctx context.Context) (string, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
		if err != nil {
			return "", err
		}
		resp, err := egress.Do(srv.Client(), req)
		if err != nil {
			return "", err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return "", fmt.Errorf("catalog returned %s", resp.Status)
		}
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			egress.BodyError(ctx, err)
		}
		return string(body), err
	}
	opt := egress.Options{ReplaySafe: true}
	value, err := egress.RunHedged(context.Background(), m, "catalog", srv.URL, opt, 100*time.Millisecond, read)
	if err != nil {
		panic(err)
	}
	fmt.Println(value, m.HedgeStats().Started)
	// Output: in stock 1
}

// Halve the destination limit on HTTP 429 and add one slot after two
// successful attempts. The response status reaches AIMD even when the
// caller accepts the response without requesting a retry.
func ExampleManager_ApplyConfiguration() {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
		}
	}))
	defer srv.Close()

	m, err := egress.Open("", nil)
	if err != nil {
		panic(err)
	}
	rev, c := m.Configuration()
	c.Enabled = true
	c.Policies["catalog"] = egress.Policy{Mode: "system"}
	c.Parallel = 8
	c.AIMD = egress.AIMDConfig{Enabled: true, SuccessThreshold: 2}
	if err := m.ApplyConfiguration(rev, c); err != nil {
		panic(err)
	}
	for range 3 {
		err := m.Run(context.Background(), "catalog", srv.URL, egress.Options{}, func(ctx context.Context) error {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
			if err != nil {
				return err
			}
			resp, err := egress.Do(srv.Client(), req)
			if err != nil {
				return err
			}
			return resp.Body.Close()
		})
		if err != nil {
			panic(err)
		}
		fmt.Println(m.AdaptiveLimits()[0].Limit)
	}
	// Output:
	// 4
	// 4
	// 5
}

// Open a circuit after two network failures in four attempts, even with
// successful calls between them. The callback simulates the transport.
func ExampleManager_ApplySettings() {
	m, err := egress.Open("", nil)
	if err != nil {
		panic(err)
	}
	rev, s := m.Settings()
	s.Enabled = true
	s.Policies["catalog"] = egress.Policy{Mode: "system"}
	s.FailureWindows["catalog"] = egress.FailureWindow{
		Size: 4, MinSamples: 4, FailurePercent: 50,
	}
	if err := m.ApplySettings(rev, s); err != nil {
		panic(err)
	}
	run := func(fail bool) error {
		return m.Run(context.Background(), "catalog", "https://catalog.example", egress.Options{}, func(ctx context.Context) error {
			if fail {
				egress.BodyError(ctx, syscall.ECONNRESET)
				return syscall.ECONNRESET
			}
			return nil
		})
	}
	for _, fail := range []bool{false, true, false, true} {
		_ = run(fail)
	}
	fmt.Println(errors.Is(run(false), egress.ErrOpen))
	// Output: true
}

// A replay-safe GET can retry a temporary 503 without changing the source IP.
func ExampleManager_Run() {
	var requests atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			http.Error(w, "try again", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprint(w, "hello")
	}))
	defer upstream.Close()

	m, err := egress.Open("", nil)
	if err != nil {
		panic(err)
	}
	view := m.View()
	view.Config.Enabled = true
	view.Config.Policies["catalog"] = egress.Policy{Mode: "system", Attempts: 2}
	if err := m.Apply(view.Revision, view.Config); err != nil {
		panic(err)
	}

	var message string
	opts := egress.Options{ReplaySafe: true}
	err = m.Run(context.Background(), "catalog", upstream.URL, opts, func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, upstream.URL, nil)
		if err != nil {
			return err
		}
		resp, err := egress.Do(upstream.Client(), req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			egress.BodyError(ctx, err)
			return err
		}
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("catalog returned %s", resp.Status)
		}
		message = string(body)
		return nil
	})
	if err != nil {
		panic(err)
	}
	fmt.Println(message, requests.Load(), m.View().Routes[0].Retries)
	// Output: hello 2 1
}

// Suppress requests to a failing service across all source addresses.
func ExampleManager_ApplyServiceBreaker() {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer upstream.Close()
	m, err := egress.Open("", nil)
	if err != nil {
		panic(err)
	}
	v := m.View()
	v.Config.Enabled = true
	v.Config.Policies["catalog"] = egress.Policy{Mode: "system"}
	if err = m.Apply(v.Revision, v.Config); err != nil {
		panic(err)
	}
	rev, rule := m.ServiceBreaker()
	rule.Enabled, rule.FailureThreshold = true, 2
	if err = m.ApplyServiceBreaker(rev, rule); err != nil {
		panic(err)
	}

	for range 3 {
		err := m.Run(context.Background(), "catalog", upstream.URL, egress.Options{}, func(ctx context.Context) error {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, upstream.URL, nil)
			if err != nil {
				return err
			}
			resp, err := egress.Do(upstream.Client(), req)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			if resp.StatusCode >= 500 {
				return fmt.Errorf("HTTP %d", resp.StatusCode)
			}
			return nil
		})
		if errors.Is(err, egress.ErrServiceOpen) {
			fmt.Println("service open")
			continue
		}
		fmt.Println(err)
	}
	fmt.Println(m.ServiceCircuits()[0].Rejected, m.Metrics().Open)
	// Output:
	// HTTP 503
	// HTTP 503
	// service open
	// 1 0
}
