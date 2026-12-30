// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"sync/atomic"
	"testing"
	"time"
)

func TestConnectionWaitDoesNotOpenCircuit(t *testing.T) {
	for _, tc := range []struct {
		name          string
		deadline      int
		clientTimeout time.Duration
		failover      bool
		hedged        bool
	}{
		{"policy", 150, 0, false, false},
		{"failover", 300, 0, true, false},
		{"client timeout", 3000, 150 * time.Millisecond, false, false},
		{"hedge", 3000, 150 * time.Millisecond, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var received atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				received.Add(1)
				io.WriteString(w, "hold")
			}))
			defer srv.Close()
			tr := srv.Client().Transport.(*http.Transport)
			tr.MaxConnsPerHost = 1
			client := &http.Client{Transport: tr, Timeout: tc.clientTimeout}

			m := fixture(t)
			edit(t, m, func(c *Config) {
				// Same source, transport and connect timeout share one pool.
				p := Policy{Mode: "fixed", Addresses: []string{"a"}, Deadline: 5000, Connect: 100}
				c.Policies["holder"] = p
				p.Deadline = tc.deadline
				if tc.failover {
					p.Mode, p.Addresses = "failover", []string{"a", "b"}
				}
				c.Policies["queued"] = p
			})

			var waits, connections, writes atomic.Int32
			setAIMD(t, m, AIMDConfig{Enabled: true})
			trace := &httptrace.ClientTrace{
				GetConn:      func(string) { waits.Add(1) },
				GotConn:      func(httptrace.GotConnInfo) { connections.Add(1) },
				WroteRequest: func(httptrace.WroteRequestInfo) { writes.Add(1) },
			}
			err := m.Run(t.Context(), "holder", srv.URL, Options{}, func(ctx context.Context) error {
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
				if err != nil {
					return err
				}
				resp, err := Do(srv.Client(), req)
				if err != nil {
					return err
				}
				// An unread HTTP/1 response holds the only connection. The
				// manager still has spare slots, so both waits are in net/http.
				defer resp.Body.Close()
				for range 2 {
					request := func(attemptCtx context.Context) error {
						if attemptCtx.Value(attemptKey{}).(*attempt).addr != "127.0.0.1" {
							return errors.New("unexpected failover during a local wait")
						}
						r := req.Clone(httptrace.WithClientTrace(attemptCtx, trace))
						res, err := Do(client, r)
						if res != nil {
							res.Body.Close()
						}
						return err
					}
					opt := Options{ReplaySafe: tc.failover}
					if tc.hedged {
						_, err = RunHedged(t.Context(), m, "queued", srv.URL, opt, 50*time.Millisecond, func(ctx context.Context) (int, error) {
							return 0, request(ctx)
						})
					} else {
						err = m.Run(t.Context(), "queued", srv.URL, opt, request)
					}
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("queued request: %v", err)
					}
				}
				if waits.Load() != 2 || connections.Load() != 0 || writes.Load() != 0 || received.Load() != 1 {
					t.Fatalf("waits=%d connections=%d writes=%d server requests=%d", waits.Load(), connections.Load(), writes.Load(), received.Load())
				}
				routes := m.View().Routes
				checkLimit(t, m, 8, 1, 0)
				if len(routes) != 1 || routes[0].State != "closed" || routes[0].Attempts != 0 || routes[0].LastError != "" {
					t.Errorf("local waits changed route health: %+v", routes)
				}
				_, err = io.Copy(io.Discard, resp.Body)
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			if err = m.Run(t.Context(), "holder", srv.URL, Options{}, getFrom(srv)); err != nil || received.Load() != 2 {
				t.Fatalf("after releasing connection: err=%v requests=%d", err, received.Load())
			}
		})
	}
}

func TestClientTimeoutWaitingForHeadersOpensCircuit(t *testing.T) {
	var received atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		received.Add(1)
		<-r.Context().Done()
	}))
	defer srv.Close()
	srv.Client().Timeout = 150 * time.Millisecond
	m := fixture(t)
	edit(t, m, func(c *Config) { c.Policies["peer"] = Policy{Mode: "system", Deadline: 3000} })
	setAIMD(t, m, AIMDConfig{Enabled: true})
	run := func() error { return m.Run(t.Context(), "peer", srv.URL, Options{}, getFrom(srv)) }
	for range 2 {
		if err := run(); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	}
	if err := run(); !errors.Is(err, ErrOpen) || received.Load() != 2 {
		t.Fatalf("expected two real requests then ErrOpen, got %v, received %d", err, received.Load())
	}
	checkLimit(t, m, 2, 0, 0)
	routes := m.View().Routes
	if len(routes) != 1 || routes[0].Attempts != 2 || routes[0].LastError != "response_timeout" {
		t.Fatalf("header timeout: %+v", routes)
	}
}
