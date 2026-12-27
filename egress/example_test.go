// SPDX-License-Identifier: Apache-2.0

package egress_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"

	"github.com/andhash/svcframe-runtime/egress"
)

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
