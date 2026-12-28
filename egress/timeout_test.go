// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/url"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

// Read through EOF so tests can also distinguish a stalled response body
// from a server that never returned headers.
func getFrom(srv *httptest.Server) func(context.Context) error {
	return func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
		if err != nil {
			return err
		}
		resp, err := Do(srv.Client(), req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if _, err = io.Copy(io.Discard, resp.Body); err != nil {
			BodyError(ctx, err)
		}
		return err
	}
}

func TestPolicyDeadlineOpensCircuit(t *testing.T) {
	for _, mode := range []string{"system", "fixed"} {
		t.Run(mode, func(t *testing.T) {
			var received atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				received.Add(1)
				<-r.Context().Done()
			}))
			defer srv.Close()

			m := fixture(t)
			edit(t, m, func(c *Config) {
				p := Policy{Mode: mode, Deadline: 200, Attempts: 2}
				if mode == "fixed" {
					p.Addresses = []string{"a"}
				}
				c.Policies["quotes"] = p
			})
			var writes atomic.Int32
			ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
				WroteRequest: func(httptrace.WroteRequestInfo) { writes.Add(1) },
			})
			run := func() error {
				return m.Run(ctx, "quotes", srv.URL, Options{ReplaySafe: mode == "fixed"}, getFrom(srv))
			}
			for n, want := range []string{"closed", "open"} {
				if err := run(); err != context.DeadlineExceeded {
					t.Fatalf("call %d: %v", n+1, err)
				}
				v := m.View()
				if len(v.Routes) != 1 || v.Routes[0].State != want || v.Routes[0].LastError != "response_timeout" ||
					v.Routes[0].Attempts != uint64(n+1) || v.Routes[0].Retries != 0 {
					t.Fatalf("call %d: routes %+v, requests received %d", n+1, v.Routes, received.Load())
				}
			}
			if err := run(); !errors.Is(err, ErrOpen) || received.Load() != 2 || writes.Load() != 2 {
				t.Fatalf("expected open circuit after two requests, got %v, received %d, traced writes %d", err, received.Load(), writes.Load())
			}
		})
	}
}

func TestFinalFailoverDeadline(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer srv.Close()
	m := fixture(t)
	edit(t, m, func(c *Config) {
		p := c.Policies["quotes"]
		p.Deadline, p.Connect = 300, 100
		p.Addresses = []string{"b", "a"}
		c.Policies["quotes"] = p
	})
	err := m.Run(t.Context(), "quotes", srv.URL, Options{ReplaySafe: true}, func(ctx context.Context) error {
		if ctx.Value(attemptKey{}).(*attempt).addr == "::1" {
			BodyError(ctx, syscall.ECONNRESET)
			return syscall.ECONNRESET
		}
		return getFrom(srv)(ctx)
	})
	routes := m.View().Routes
	if err != context.DeadlineExceeded || len(routes) != 2 || routes[0].Address != "127.0.0.1" ||
		routes[0].State != "open" || routes[0].Retries != 1 || routes[0].LastError != "response_timeout" {
		t.Fatalf("last attempt: err=%v routes=%+v", err, routes)
	}
}

func TestDeadlineDoesNotPenalizeRoute(t *testing.T) {
	for _, phase := range []string{"parent deadline", "parent canceled", "before dispatch", "redirect", "response body"} {
		t.Run(phase, func(t *testing.T) {
			parent, cancel := context.WithCancel(t.Context())
			defer cancel()
			var received atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				received.Add(1)
				switch phase {
				case "parent canceled":
					cancel()
				case "redirect":
					http.Redirect(w, r, "/next", http.StatusFound)
					return
				case "response body":
					w.(http.Flusher).Flush()
				}
				<-r.Context().Done()
			}))
			defer srv.Close()
			m := fixture(t)
			deadline := 200
			if phase == "parent canceled" || phase == "parent deadline" {
				deadline = 3000
			}
			edit(t, m, func(c *Config) {
				c.Policies["quotes"] = Policy{Mode: "system", Deadline: deadline, Breaker: Breaker{1, 1, 1, 2}}
			})
			wantErr, wantRequests := context.DeadlineExceeded, int32(1)
			switch phase {
			case "parent deadline":
				var stop context.CancelFunc
				parent, stop = context.WithTimeout(parent, 200*time.Millisecond)
				defer stop()
			case "parent canceled":
				wantErr = context.Canceled
			case "redirect":
				// The first request was written, but the next one never starts.
				srv.Client().CheckRedirect = func(r *http.Request, _ []*http.Request) error {
					<-r.Context().Done()
					return r.Context().Err()
				}
			case "before dispatch":
				// Enter Client.Do but spend the budget before a request is written.
				wantRequests = 0
				srv.Client().Transport.(*http.Transport).Proxy = func(r *http.Request) (*url.URL, error) {
					<-r.Context().Done()
					return nil, r.Context().Err()
				}
			}
			err := m.Run(parent, "quotes", srv.URL, Options{}, getFrom(srv))
			routes := m.View().Routes
			if err != wantErr || received.Load() != wantRequests || len(routes) != 1 || routes[0].State != "closed" ||
				routes[0].Attempts != 0 || routes[0].LastError != "" {
				t.Fatalf("err=%v received=%d routes=%+v", err, received.Load(), routes)
			}
		})
	}
}

func TestPolicyDeadlineWaitingForSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := fixture(t)
		edit(t, m, func(c *Config) {
			c.Parallel = 1
			c.Policies["short"] = Policy{Mode: "system", Deadline: 100}
		})
		wait := func(opt Options) {
			err := m.Run(t.Context(), "short", example, opt, func(context.Context) error {
				t.Fatal("attempt started without a slot")
				return nil
			})
			if err != context.DeadlineExceeded {
				t.Fatal(err)
			}
		}
		slots := make(chan struct{}, 1)
		slots <- struct{}{}
		wait(Options{Slots: slots})
		err := m.Run(t.Context(), "quotes", example, Options{}, func(context.Context) error {
			wait(Options{})
			return nil
		})
		routes := m.View().Routes
		if err != nil || len(routes) != 1 || routes[0].Success != 1 || routes[0].Attempts != 1 {
			t.Fatalf("err=%v routes=%+v", err, routes)
		}
	})
}
