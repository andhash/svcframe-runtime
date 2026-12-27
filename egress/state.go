// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"math/rand/v2"
	"net/http"
	"slices"
	"sort"
	"sync"
	"time"
)

// Event describes a configuration or route change. It omits URL paths,
// query strings, payloads and headers.
type Event struct {
	At       time.Time `json:"at"`
	Host     string    `json:"host,omitempty"`
	Policy   string    `json:"policy,omitempty"`
	From     string    `json:"from,omitempty"`
	To       string    `json:"to,omitempty"`
	Reason   string    `json:"reason"`
	Duration int64     `json:"duration_ms,omitempty"`
}

// Route reports health for a destination and source address across policies.
// State is "closed", "open" or "half_open". P95 is the 95th percentile of
// up to 128 recent attempt durations in milliseconds.
type Route struct {
	Host      string    `json:"host"`
	Address   string    `json:"address"`
	State     string    `json:"state"`
	Until     time.Time `json:"retry_at,omitzero"`
	Attempts  uint64    `json:"attempts"`
	Success   uint64    `json:"success"`
	Retries   uint64    `json:"retries"`
	Switches  uint64    `json:"switches"`
	P95       int64     `json:"p95_ms"`
	LastError string    `json:"last_error,omitempty"`
	LastAt    time.Time `json:"last_at,omitzero"`
}

// Target identifies the active source address for a host and policy.
type Target struct {
	Host    string `json:"host"`
	Policy  string `json:"policy"`
	Address string `json:"address"`
}

// View is a snapshot of settings, local addresses and runtime diagnostics.
// Events contains up to 100 recent transitions. Suppressed counts retries
// denied by the manager or destination retry budget.
type View struct {
	Revision   string   `json:"revision"`
	Config     Config   `json:"config"`
	Local      []string `json:"local_ips"`
	Routes     []Route  `json:"routes"`
	Active     []Target `json:"active"`
	Events     []Event  `json:"events"`
	Suppressed uint64   `json:"suppressed_retries"`
}
type routeState struct {
	Route
	failures, recoveries, trips int
	probing                     bool
	opened                      time.Time
	samples                     [128]int64
	epoch                       uint64
}
type destination struct {
	slots  chan struct{}
	routes map[string]*routeState
	active map[string]string
	// Limit retries per destination as well as across the process.
	budget bucket
}
type bucket struct {
	tokens float64
	last   time.Time
}

func (b *bucket) available(now time.Time, rate int) bool {
	capacity := float64(rate)
	if b.last.IsZero() {
		b.tokens = capacity
	} else {
		b.tokens = min(capacity, b.tokens+now.Sub(b.last).Minutes()*capacity)
	}
	b.last = now
	return b.tokens >= 1
}

type generation struct {
	cfg        Config
	rev        string
	mu         sync.Mutex
	retired    bool
	pools      map[poolKey]*http.Transport
	hosts      map[string]*destination
	events     []Event
	budget     bucket
	suppressed uint64
}

func newGeneration(c Config) *generation {
	return &generation{cfg: c, rev: revision(c), pools: map[poolKey]*http.Transport{}, hosts: map[string]*destination{}}
}
func (g *generation) record(e Event) {
	if len(g.events) == 100 {
		g.events = g.events[1:]
	}
	g.events = append(g.events, e)
}
func (g *generation) target(host string) *destination {
	g.mu.Lock()
	defer g.mu.Unlock()
	if d := g.hosts[host]; d != nil {
		return d
	}
	// User-defined provider URLs must not create an unbounded metrics map.
	if len(g.hosts) >= 512 {
		return nil
	}
	d := &destination{slots: make(chan struct{}, g.cfg.Parallel), routes: map[string]*routeState{}, active: map[string]string{}}
	g.hosts[host] = d
	return d
}
func (g *generation) retryAllowed(d *destination) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	rate := g.cfg.RetryPerMinute
	if !g.budget.available(now, rate) || !d.budget.available(now, min(rate, 10)) {
		g.suppressed++
		return false
	}
	g.budget.tokens--
	d.budget.tokens--
	return true
}

// A lease reserves the sole recovery probe for this destination/address.
// Epochs prevent late completions from a previous outage closing a new circuit.
type lease struct {
	route *routeState
	epoch uint64
	probe bool
}

func (g *generation) pick(d *destination, host string, p Policy, skip map[string]bool) lease {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	names := p.Addresses
	if p.Mode == "system" {
		names = []string{""}
	}
	for _, name := range names {
		addr := g.cfg.Addresses[name].IP
		if name == "" {
			addr = "system"
		}
		if skip[addr] {
			continue
		}
		r := d.routes[addr]
		if r == nil {
			r = &routeState{Route: Route{Host: host, Address: addr, State: "closed"}}
			d.routes[addr] = r
		}
		if r.State != "closed" {
			if r.probing || now.Before(r.Until) {
				continue
			}
			r.State = "half_open"
			r.probing = true
		}
		return lease{r, r.epoch, r.probing}
	}
	return lease{}
}
func (g *generation) finish(d *destination, l lease, policy string, b Breaker, started time.Time, retry bool, result outcome) {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now().UTC()
	r := l.route
	if result.reason == "canceled" {
		if l.probe && r.epoch == l.epoch {
			r.probing = false
		}
		return
	}
	r.samples[r.Attempts%128] = max(int64(1), now.Sub(started).Milliseconds())
	r.Attempts++
	r.LastAt = now
	r.LastError = result.reason
	if retry {
		r.Retries++
	}
	if result.reason == "" {
		r.Success++
	}
	if r.epoch != l.epoch {
		return
	}
	r.probing = false
	event := Event{At: now, Host: r.Host, Policy: policy, From: r.Address}
	if result.link {
		r.failures++
		r.recoveries = 0
		if !l.probe && r.failures < b.Failure {
			return
		}
		r.State = "open"
		r.trips++
		r.epoch++
		if r.opened.IsZero() {
			r.opened = now
		}
		// Bounded exponential cooldown with jitter. Only live traffic probes recovery.
		delay := min(int64(b.MaxCooldown), int64(b.Cooldown)<<min(20, r.trips-1))
		r.Until = now.Add(time.Duration(float64(time.Second) * float64(delay) * (0.9 + 0.1*rand.Float64())))
		event.Reason = "open_" + result.reason
		g.record(event)
		return
	}
	// Auth failures, malformed payloads and throttling never trigger IP rotation.
	// They also cannot establish that the application recovered.
	if result.reason != "" {
		if l.probe {
			r.Until = now.Add(time.Duration(b.Cooldown) * time.Second)
			r.recoveries = 0
		}
		return
	}
	r.failures = 0
	if l.probe {
		r.recoveries++
		if r.recoveries < b.Recovery {
			r.Until = now.Add(time.Duration(b.Cooldown) * time.Second)
			return
		}
		event.Reason = "recovered"
		event.Duration = now.Sub(r.opened).Milliseconds()
		g.record(event)
		r.State = "closed"
		r.Until = time.Time{}
		r.opened = time.Time{}
		r.recoveries = 0
		r.trips = 0
		r.epoch++
	}
	previous := d.active[policy]
	// The very first request may already need the backup.
	if p := g.cfg.Policies[policy]; previous == "" && p.Mode == "failover" {
		previous = g.cfg.Addresses[p.Addresses[0]].IP
	}
	if previous != "" && previous != r.Address {
		r.Switches++
		g.record(Event{At: now, Host: r.Host, Policy: policy, From: previous, To: r.Address, Reason: "switched"})
	}
	d.active[policy] = r.Address
}

// View returns a snapshot that the caller can edit without changing live
// settings. Pass the snapshot's Revision and edited Config to [Manager.Apply].
func (m *Manager) View() View {
	g := m.current.Load()
	v := View{Revision: g.rev, Local: LocalIPs(), Routes: []Route{}, Active: []Target{}, Events: []Event{}}
	// Config contains maps and slices. Never publish references to live state.
	v.Config = cloneConfig(g.cfg)
	g.mu.Lock()
	v.Suppressed = g.suppressed
	v.Events = append(v.Events, g.events...)
	for host, d := range g.hosts {
		for name, addr := range d.active {
			v.Active = append(v.Active, Target{host, name, addr})
		}
		for _, r := range d.routes {
			row := r.Route
			if n := int(min(r.Attempts, 128)); n > 0 {
				samples := r.samples
				slices.Sort(samples[:n])
				row.P95 = samples[(95*n-1)/100]
			}
			v.Routes = append(v.Routes, row)
		}
	}
	g.mu.Unlock()
	sort.Slice(v.Routes, func(i, j int) bool {
		a, b := v.Routes[i], v.Routes[j]
		return a.Host < b.Host || a.Host == b.Host && a.Address < b.Address
	})
	sort.Slice(v.Active, func(i, j int) bool {
		a, b := v.Active[i], v.Active[j]
		return a.Host < b.Host || a.Host == b.Host && a.Policy < b.Policy
	})
	return v
}
