// SPDX-License-Identifier: Apache-2.0

package svcframe_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/andhash/svcframe-runtime"
)

func TestServerDefaults(t *testing.T) {
	mux := http.NewServeMux()
	srv := svcframe.Server("127.0.0.1:0", mux)
	if srv.Addr != "127.0.0.1:0" || srv.Handler != mux ||
		srv.ReadHeaderTimeout != 5*time.Second || srv.ReadTimeout != 10*time.Second ||
		srv.IdleTimeout != time.Minute || srv.WriteTimeout != 0 {
		t.Fatalf("unexpected server defaults: %+v", srv)
	}
}

func TestServeListenError(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	srv := svcframe.Server(occupied.Addr().String(), http.NotFoundHandler())
	var op *net.OpError
	if err := svcframe.Serve(ctx, srv, time.Second); !errors.As(err, &op) || op.Op != "listen" {
		t.Fatalf("expected a listen error, got %v", err)
	}
}

// Use the listener chosen by ListenAndServe itself. No polling, fixed ports
// or gap between reserving a port and starting the service.
func startServer(t *testing.T, srv *http.Server, timeout time.Duration) (string, context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, stop := context.WithCancel(t.Context())
	ready := make(chan string, 1)
	srv.BaseContext = func(l net.Listener) context.Context {
		ready <- l.Addr().String()
		return context.Background()
	}
	done := make(chan error, 1)
	t.Cleanup(func() {
		stop()
		srv.Close()
	})
	go func() { done <- svcframe.Serve(ctx, srv, timeout) }()
	select {
	case addr := <-ready:
		return addr, stop, done
	case err := <-done:
		t.Fatalf("server exited before listening: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("server did not start")
	}
	return "", nil, nil
}

func await[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for server event")
	}
	var zero T
	return zero
}

func TestServeExternalClose(t *testing.T) {
	srv := svcframe.Server("127.0.0.1:0", http.NotFoundHandler())
	_, _, done := startServer(t, srv, time.Second)
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	if err := await(t, done); err != nil {
		t.Fatalf("external Close: %v", err)
	}
}

func TestServeShutdown(t *testing.T) {
	for _, tc := range []struct {
		name    string
		timeout time.Duration
		force   bool
	}{
		{"drain", 3 * time.Second, false},
		{"force close", 50 * time.Millisecond, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entered, release, shutdown := make(chan struct{}), make(chan struct{}), make(chan struct{})
			canceled := make(chan error, 1)
			srv := svcframe.Server("127.0.0.1:0", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				close(entered)
				select {
				case <-release:
					io.WriteString(w, "complete")
				case <-r.Context().Done():
					canceled <- r.Context().Err()
				}
			}))
			srv.RegisterOnShutdown(func() { close(shutdown) })
			addr, stop, done := startServer(t, srv, tc.timeout)
			client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 5 * time.Second}
			type reply struct {
				body string
				err  error
			}
			result := make(chan reply, 1)
			go func() {
				res, err := client.Get("http://" + addr + "/")
				if err != nil {
					result <- reply{err: err}
					return
				}
				defer res.Body.Close()
				data, err := io.ReadAll(res.Body)
				result <- reply{string(data), err}
			}()
			await(t, entered)
			stop()
			await(t, shutdown)
			if tc.force {
				if err := await(t, done); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("shutdown timeout: %v", err)
				}
				if err := await(t, canceled); !errors.Is(err, context.Canceled) {
					t.Fatalf("request context: %v", err)
				}
				if r := await(t, result); r.err == nil {
					t.Fatalf("request survived forced close: %+v", r)
				}
				return
			}
			if conn, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
				conn.Close()
				t.Fatal("accepted a connection while draining")
			}
			select {
			case err := <-done:
				t.Fatalf("Serve returned with an active request: %v", err)
			default:
			}
			close(release)
			if r := await(t, result); r.err != nil || r.body != "complete" {
				t.Fatalf("in-flight request: %+v", r)
			}
			if err := await(t, done); err != nil {
				t.Fatalf("graceful shutdown: %v", err)
			}
		})
	}
}
