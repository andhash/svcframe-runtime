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

// Options controls one [Manager.Run] or [RunHedged] operation. The zero value allows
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
	status      int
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
	waiting    atomic.Bool // transport queue, before a dial or a connection
	completed  atomic.Bool // HTTP exchange or callback has returned
	headers    bool
	status     int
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
	trace := &httptrace.ClientTrace{
		GetConn: func(string) {
			a.written.Store(false)
			a.waiting.Store(true)
		},
		DNSStart:     func(httptrace.DNSStartInfo) { a.waiting.Store(false) },
		ConnectStart: func(string, string) { a.waiting.Store(false) },
		GotConn:      func(httptrace.GotConnInfo) { a.waiting.Store(false) },
		WroteRequest: func(info httptrace.WroteRequestInfo) { a.written.Store(info.Err == nil) },
	}
	resp, err := c.Do(req.WithContext(httptrace.WithClientTrace(req.Context(), trace)))
	a.completed.Store(true)
	if err != nil {
		a.result = classify(err)
		if a.result.reason == "response_timeout" {
			if a.waiting.Load() {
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
	a.status = status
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

// Select a generation and pin its destination together so expiration
// cannot detach the state of a queued, running or backing-off operation.
func (m *Manager) begin(name, rawURL string) (*generation, Policy, *destination, error) {
	u, parseErr := url.Parse(rawURL)
	host, endpointErr := endpoint(u)
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	g := m.current.Load()
	p, ok := g.cfg.Policies[name]
	if !ok || !g.cfg.Enabled {
		return nil, Policy{}, nil, ErrPolicy
	}
	if parseErr != nil || endpointErr != nil {
		return nil, Policy{}, nil, errors.New("invalid egress endpoint")
	}
	g.expireIdle()
	d := g.target(host)
	if d == nil {
		return nil, Policy{}, nil, ErrBusy
	}
	d.users++
	return g, p, d, nil
}

// Run executes fn under the named policy for rawURL. The policy deadline
// covers slot waits, attempts and backoff. [ErrServiceOpen] rejects a first
// attempt when the optional HTTP circuit is open. A blocked retry returns
// the last callback error. [AdmissionConfig] can reject
// waits with [ErrQueueFull] or [ErrQueueTimeout]. Each invocation must build a
// fresh request with its supplied context, including any body and signature.
// If the policy deadline expires while waiting for response headers after
// a successful write, the breaker counts a route failure. A timeout in the
// transport's connection queue does not affect route health or trigger a
// retry. Cancellation or expiration of the parent context is also neutral.
//
// Returning nil ends the operation even for an HTTP error status. A retry
// requires a non-nil error, a retryable outcome, ReplaySafe and available
// budget. If the retry budget is exhausted, Run returns the last error
// without waiting for backoff or Retry-After. Report read failures with
// [BodyError] and transient application failures with [Retry]. Let Run own
// the retry loop. Run always invokes fn sequentially. Use [RunHedged]
// to opt into concurrent attempts.
func (m *Manager) Run(parent context.Context, name, rawURL string, opt Options, fn func(context.Context) error) error {
	_, err := run(parent, m, name, rawURL, opt, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, fn(ctx)
	}, nil)
	return err
}

// Only RunHedged supplies a custom first attempt. Keep the ordinary
// callback out of goroutines so its captures can stay on the stack.
func run[T any](parent context.Context, m *Manager, name, rawURL string, opt Options, fn func(context.Context) (T, error), first func(context.Context, *attempt, lease) attemptResult[T]) (T, error) {
	var zero T
	if m == nil {
		return zero, ErrPolicy
	}
	g, p, d, err := m.begin(name, rawURL)
	if err != nil {
		return zero, err
	}
	defer g.unpin(d)
	host := d.host
	ctx, cancel := context.WithTimeout(parent, time.Duration(p.Deadline)*time.Millisecond)
	defer cancel()
	skip := map[string]bool{}
	var last error
	for n := 0; n < p.Attempts; n++ {
		kind, err := g.acquire(ctx, d, opt.Slots, n > 0)
		if kind == deniedRetry || (last != nil && err == ErrServiceOpen) {
			return zero, last
		}
		if err != nil {
			if last != nil && errors.Is(err, ErrOverloaded) {
				return zero, errors.Join(last, err)
			}
			return zero, err
		}
		lease := g.pick(d, host, name, skip, kind)
		if lease.route == nil {
			g.releaseSlots(d, opt.Slots)
			if last != nil {
				return zero, last
			}
			if lease.serviceDenied {
				return zero, ErrServiceOpen
			}
			return zero, ErrOpen
		}
		a := &attempt{g: g, p: p, host: host, addr: lease.route.Address}
		var r attemptResult[T]
		if first != nil && n == 0 {
			r = first(ctx, a, lease)
		} else {
			r = serialAttempt(parent, ctx, name, opt, a, lease, n, len(skip), fn)
		}
		last = r.err
		result := r.outcome
		if last == nil {
			return r.value, nil
		}
		if lease.serviceProbe || !opt.ReplaySafe || !result.retry || n+1 >= p.Attempts {
			return zero, last
		}
		if result.link && p.Mode == "failover" {
			skip[lease.route.Address] = true
			if len(skip) >= len(p.Addresses) {
				return zero, last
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
		if !fits(ctx, delay) {
			return zero, last
		}
		stop, ok := g.allowRetryWait(d)
		if !ok {
			return zero, last
		}
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-stop:
			return zero, last
		case <-time.After(delay):
		}
	}
	return zero, last
}

// The policy always supplies an operation deadline.
func fits(ctx context.Context, delay time.Duration) bool {
	end, _ := ctx.Deadline()
	return time.Until(end) > delay
}

type attemptResult[T any] struct {
	value   T
	err     error
	outcome outcome
}

func serialAttempt[T any](parent, ctx context.Context, name string, opt Options, a *attempt, l lease, n, skipped int, fn func(context.Context) (T, error)) (r attemptResult[T]) {
	defer a.g.releaseSlots(l.dest, opt.Slots)
	start := time.Now()
	// A panic must also release the half-open probe and concurrency slots.
	r.outcome = outcome{reason: "canceled"}
	defer func() { a.g.finish(l, name, a.p.Breaker, start, n > 0, r.outcome) }()
	// Reserve time for a backup if the peer accepts TCP but never sends headers.
	attemptCtx := ctx
	// A service probe cannot retry, so it owns the whole remaining deadline.
	if !l.serviceProbe && a.p.Mode == "failover" && opt.ReplaySafe {
		remaining := min(a.p.Attempts-n, len(a.p.Addresses)-skipped)
		if remaining > 1 {
			deadline, _ := ctx.Deadline()
			var stop context.CancelFunc
			attemptCtx, stop = context.WithTimeout(ctx, time.Until(deadline)/time.Duration(remaining))
			defer stop()
		}
	}
	return invoke(parent, ctx, attemptCtx, a, fn)
}

func invoke[T any](parent, ctx, attemptCtx context.Context, a *attempt, fn func(context.Context) (T, error)) attemptResult[T] {
	value, last := fn(context.WithValue(attemptCtx, attemptKey{}, a))
	result := a.result
	result.status = a.status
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
	return attemptResult[T]{value, last, result}
}
