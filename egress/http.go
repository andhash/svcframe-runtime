// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

// Options controls one [Manager.Run] operation. The zero value allows
// one attempt with only the manager's concurrency limit.
type Options struct {
	// ReplaySafe permits retries when repeating the operation is safe even
	// if the previous attempt reached the server.
	ReplaySafe bool
	// Slots optionally limits concurrent attempts across calls. Share an
	// initially empty buffered channel whose capacity is the desired limit.
	Slots chan struct{}
}
type outcome struct {
	reason      string
	link, retry bool
	delay       time.Duration
}
type attemptKey struct{}
type attempt struct {
	g          *generation
	p          Policy
	host, addr string
	result     outcome
	used       bool
	written    atomic.Bool
	headers    bool
}
type poolKey struct {
	base    *http.Transport
	ip      string
	connect int
}

// ErrOpen indicates that no eligible route was available for the first attempt.
var ErrOpen = errors.New("no healthy outbound route")

// ErrBusy indicates that a new destination would exceed the limit of 512
// distinct host and port pairs tracked by a manager.
var ErrBusy = errors.New("too many outbound destinations")

// Endpoint keys are independent of request parameters or secrets in paths.
func endpoint(u *url.URL) (string, error) {
	if u == nil || u.Hostname() == "" || (u.Scheme != "https" && u.Scheme != "http") {
		return "", errors.New("invalid egress endpoint")
	}
	port := u.Port()
	if port == "" {
		port = "443"
		if u.Scheme == "http" {
			port = "80"
		}
	}
	return net.JoinHostPort(strings.ToLower(u.Hostname()), port), nil
}

func (a *attempt) client(base *http.Client) (*http.Client, error) {
	if base == nil {
		base = http.DefaultClient
	}
	clone := *base
	original := base.Transport
	if original == nil {
		original = http.DefaultTransport
	}
	t, ok := original.(*http.Transport)
	if !ok || t.DialTLS != nil || t.DialTLSContext != nil {
		return nil, errors.New("egress requires a standard HTTP transport")
	}
	k := poolKey{t, a.addr, a.p.Connect}
	g := a.g
	g.mu.Lock()
	pooled := g.pools[k]
	if pooled == nil {
		pooled = t.Clone()
		d := &net.Dialer{Timeout: time.Duration(a.p.Connect) * time.Millisecond, KeepAlive: 30 * time.Second}
		if a.addr != "system" {
			// Binding selects a local address; it does not change host routes.
			// Explicit routes require a direct connection rather than an ambient proxy.
			if t.Proxy != nil {
				// Reject proxy-bound requests in Do instead of silently bypassing policy.
				pooled.Proxy = nil
			}
			d.LocalAddr = &net.TCPAddr{IP: net.ParseIP(a.addr)}
		}
		pooled.DialContext = d.DialContext
		if !g.retired {
			g.pools[k] = pooled
		} else {
			pooled.DisableKeepAlives = true
		}
	}
	g.mu.Unlock()
	clone.Transport = pooled
	originalRedirect := base.CheckRedirect
	clone.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		// The previous exchange received headers. A redirect starts a new one.
		a.written.Store(false)
		host, _ := endpoint(req.URL)
		if host != a.host || len(via) >= 5 || req.URL.Scheme != via[0].URL.Scheme || via[0].Method != http.MethodGet {
			return http.ErrUseLastResponse
		}
		if originalRedirect != nil {
			return originalRedirect(req, via)
		}
		return nil
	}
	return &clone, nil
}

// Do performs one HTTP exchange for a [Manager.Run] attempt. Build req with
// the callback context and the same destination. Inspect the response status,
// read the body and close it before returning from the callback.
//
// A nil client selects [http.DefaultClient]. Managed requests require a
// standard [http.Transport] without custom TLS dialers. Bound source IPs
// require a direct connection. Outside an attempt, Do calls client.Do directly.
func Do(client *http.Client, req *http.Request) (*http.Response, error) {
	a, _ := req.Context().Value(attemptKey{}).(*attempt)
	if a == nil {
		if client == nil {
			client = http.DefaultClient
		}
		return client.Do(req)
	}
	host, err := endpoint(req.URL)
	if err != nil || host != a.host || a.used {
		return nil, errors.New("egress attempt endpoint mismatch")
	}
	a.used = true
	if a.addr != "system" {
		var tr http.RoundTripper = http.DefaultTransport
		if client != nil && client.Transport != nil {
			tr = client.Transport
		}
		if t, ok := tr.(*http.Transport); ok && t.Proxy != nil {
			if proxy, e := t.Proxy(req); e != nil || proxy != nil {
				return nil, errors.New("bound egress cannot use a proxy")
			}
		}
	}
	c, err := a.client(client)
	if err != nil {
		return nil, err
	}
	// GetConn also fires when MaxConnsPerHost queues the request. Distinguish
	// that wait from a new dial or an acquired connection. Trace hooks may
	// run concurrently and the transport can start another exchange.
	var waiting atomic.Bool
	trace := &httptrace.ClientTrace{
		GetConn: func(string) {
			a.written.Store(false)
			waiting.Store(true)
		},
		DNSStart:     func(httptrace.DNSStartInfo) { waiting.Store(false) },
		ConnectStart: func(string, string) { waiting.Store(false) },
		GotConn:      func(httptrace.GotConnInfo) { waiting.Store(false) },
		WroteRequest: func(info httptrace.WroteRequestInfo) { a.written.Store(info.Err == nil) },
	}
	resp, err := c.Do(req.WithContext(httptrace.WithClientTrace(req.Context(), trace)))
	if err != nil {
		a.result = classify(err)
		if a.result.reason == "response_timeout" {
			if waiting.Load() {
				// Return the timeout to the caller without recording a route
				// attempt or spending retry budget on a different source.
				a.result = outcome{reason: "canceled"}
			} else {
				a.result.link = true
			}
		}
		return resp, err
	}
	a.headers = true
	status := resp.StatusCode
	if status >= 300 {
		a.result = outcome{reason: fmt.Sprintf("http_%d", status), retry: status == 408 || status == 429 || status >= 500}
		if h := resp.Header.Get("Retry-After"); h != "" {
			if n, e := strconv.ParseUint(strings.TrimSpace(h), 10, 64); e == nil {
				a.result.delay = time.Duration(min(n, 86400)) * time.Second
			} else if date, e := http.ParseTime(h); e == nil {
				a.result.delay = time.Until(date)
			}
		}
	}
	return resp, nil
}

// BodyError classifies a body read failure after headers arrive. Pass the
// attempt context and return the error from the [Manager.Run] callback.
func BodyError(ctx context.Context, err error) {
	if a, _ := ctx.Value(attemptKey{}).(*attempt); a != nil {
		a.result = classify(err)
	}
}
func classify(err error) outcome {
	var dns *net.DNSError
	var cert *tls.CertificateVerificationError
	var op *net.OpError
	var network net.Error
	switch {
	case errors.Is(err, context.Canceled):
		return outcome{reason: "canceled"}
	case errors.As(err, &dns):
		return outcome{reason: "dns", retry: dns.IsTemporary || dns.IsTimeout}
	case errors.As(err, &cert):
		return outcome{reason: "tls_certificate"}
	case errors.Is(err, syscall.ECONNRESET), errors.Is(err, syscall.ECONNREFUSED), errors.Is(err, syscall.ENETUNREACH), errors.Is(err, syscall.EHOSTUNREACH), errors.Is(err, syscall.EADDRNOTAVAIL):
		return outcome{reason: "connection", link: true, retry: true}
	case errors.As(err, &network) && network.Timeout():
		if errors.As(err, &op) && op.Op == "dial" {
			return outcome{reason: "connect_timeout", link: true, retry: true}
		}
		return outcome{reason: "response_timeout", retry: true}
	case errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, io.EOF):
		return outcome{reason: "incomplete_response", retry: true}
	}
	return outcome{reason: "transport"}
}

// Retry marks an otherwise unclassified application failure as transient.
// Call it with the attempt context and return an error from the callback.
// The same replay rules and budget apply without penalizing the address.
func Retry(ctx context.Context) {
	if a, _ := ctx.Value(attemptKey{}).(*attempt); a != nil && a.result.reason == "" {
		a.result = outcome{reason: "application", retry: true}
	}
}
func acquire(ctx context.Context, slots chan struct{}) error {
	if slots == nil {
		return ctx.Err()
	}
	select {
	case slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Run executes fn under the named policy for rawURL. The policy deadline
// covers slot waits, attempts and backoff. Each invocation must build a
// fresh request with its supplied context, including any body and signature.
// If the policy deadline expires while waiting for response headers after
// a successful write, the breaker counts a route failure. A timeout in the
// transport's connection queue does not affect route health or trigger a
// retry. Cancellation or expiration of the parent context is also neutral.
//
// Returning nil ends the operation even for an HTTP error status. A retry
// requires a non-nil error, a retryable outcome, ReplaySafe and available
// budget. Report read failures with [BodyError] and transient application
// failures with [Retry]. Let Run own the retry loop.
func (m *Manager) Run(parent context.Context, name, rawURL string, opt Options, fn func(context.Context) error) error {
	if m == nil {
		return ErrPolicy
	}
	g := m.current.Load()
	p, ok := g.cfg.Policies[name]
	if !ok || !g.cfg.Enabled {
		return ErrPolicy
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return errors.New("invalid egress endpoint")
	}
	host, err := endpoint(u)
	if err != nil {
		return err
	}
	d := g.target(host)
	if d == nil {
		return ErrBusy
	}
	ctx, cancel := context.WithTimeout(parent, time.Duration(p.Deadline)*time.Millisecond)
	defer cancel()
	skip := map[string]bool{}
	var last error
	for n := 0; n < p.Attempts; n++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if n > 0 && !g.retryAllowed(d) {
			return last
		}
		if err := g.acquire(ctx, d); err != nil {
			return err
		}
		if err := acquire(ctx, opt.Slots); err != nil {
			g.release(d)
			return err
		}
		lease := g.pick(d, host, name, skip)
		var result outcome
		func() {
			defer func() {
				g.release(d)
				if opt.Slots != nil {
					<-opt.Slots
				}
			}()
			if lease.route == nil {
				return
			}
			start := time.Now()
			a := &attempt{g: g, p: p, host: host, addr: lease.route.Address}
			// A panic must also release the half-open probe and concurrency slots.
			result = outcome{reason: "canceled"}
			defer func() { g.finish(lease, name, p.Breaker, start, n > 0, result) }()
			// Reserve time for a backup if the peer accepts TCP but never
			// sends headers. Caller cancellation never counts against a route.
			attemptCtx := ctx
			if p.Mode == "failover" && opt.ReplaySafe {
				remaining := min(p.Attempts-n, len(p.Addresses)-len(skip))
				if remaining > 1 {
					deadline, _ := ctx.Deadline()
					var stop context.CancelFunc
					attemptCtx, stop = context.WithTimeout(ctx, time.Until(deadline)/time.Duration(remaining))
					defer stop()
				}
			}
			last = fn(context.WithValue(attemptCtx, attemptKey{}, a))
			result = a.result
			if err := ctx.Err(); err != nil {
				last = err
				// The whole operation is over. Keep a real header timeout for
				// the breaker, but never schedule a retry on an expired budget.
				if parent.Err() == nil && a.written.Load() && !a.headers && result.reason == "response_timeout" {
					result.retry = false
				} else {
					result = outcome{reason: "canceled"}
				}
			} else if errors.Is(attemptCtx.Err(), context.DeadlineExceeded) && !a.headers && a.written.Load() && (result.reason == "" || result.reason == "response_timeout") {
				last = context.DeadlineExceeded
				result = outcome{reason: "response_timeout", link: true, retry: true}
			} else if last != nil && result.reason == "" {
				result.reason = "application"
			}
		}()
		if lease.route == nil {
			if last != nil {
				return last
			}
			return ErrOpen
		}
		if last == nil || !opt.ReplaySafe || !result.retry || n+1 >= p.Attempts {
			return last
		}
		if result.link && p.Mode == "failover" {
			skip[lease.route.Address] = true
			if len(skip) >= len(p.Addresses) {
				return last
			}
			continue
		}
		// HTTP 429/5xx never authorize a switch of source address.
		if !result.link && p.Mode == "failover" {
			for _, addr := range g.paths[name].sources {
				if addr != lease.route.Address {
					skip[addr] = true
				}
			}
		}
		delay := max(result.delay, time.Duration(50+rand.IntN(101))*time.Millisecond<<n)
		if end, _ := ctx.Deadline(); time.Until(end) <= delay {
			return last
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
	return last
}
