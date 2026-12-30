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

	"github.com/andhash/svcframe-runtime/egress"
)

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
