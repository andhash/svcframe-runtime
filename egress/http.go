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
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Options.ReplaySafe must be explicitly granted by the application. In
// particular, an ambiguous payment result must never cause a second payment.
type Options struct {
	ReplaySafe bool
	Slots      chan struct{}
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
	sent       bool
	headers    bool
}
type poolKey struct {
	base    *http.Transport
	ip      string
	connect int
}

var ErrOpen = errors.New("no healthy outbound route")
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

// Do performs the single HTTP exchange in a Run attempt. Callers must consume
// and close the response inside the callback, while the deadline is active.
func Do(client *http.Client, req *http.Request) (*http.Response, error) {
	a, _ := req.Context().Value(attemptKey{}).(*attempt)
	if a == nil {
		if client == nil {
			client = http.DefaultClient
		}
		return client.Do(req)
	}
	host, err := endpoint(req.URL)
	if err != nil || host != a.host || a.sent {
		return nil, errors.New("egress attempt endpoint mismatch")
	}
	a.sent = true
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
	resp, err := c.Do(req)
	if err != nil {
		a.result = classify(err)
		if a.result.reason == "response_timeout" {
			a.result.link = true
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

// BodyError records failures after headers arrive. No raw error or URL is
// retained in the event stream.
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

// Retry permits application-level transient failures (such as an empty page)
// to consume the same attempt budget, without penalizing a healthy address.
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

// Run is the sole owner of retries. The callback must rebuild any signed
// request anew using its supplied context on each invocation.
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
		if err := acquire(ctx, d.slots); err != nil {
			return err
		}
		if err := acquire(ctx, opt.Slots); err != nil {
			<-d.slots
			return err
		}
		lease := g.pick(d, host, p, skip)
		var result outcome
		func() {
			defer func() {
				<-d.slots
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
			defer func() { g.finish(d, lease, name, p.Breaker, start, n > 0, result) }()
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
			if ctx.Err() != nil {
				result = outcome{reason: "canceled"}
				last = ctx.Err()
			} else if errors.Is(attemptCtx.Err(), context.DeadlineExceeded) && !a.headers && a.sent && (result.reason == "" || result.reason == "response_timeout") {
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
			for _, alias := range p.Addresses {
				addr := g.cfg.Addresses[alias].IP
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
