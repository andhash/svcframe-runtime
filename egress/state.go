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

// Limits belong to the manager, including attempts queued or running under
// older configurations. mu also protects the mutable maps shared by revisions.
type managerState struct {
	mu                      sync.Mutex
	hosts                   map[string]*destination
	serviceBreaker          ServiceBreakerConfig
	serviceTotals           ServiceBreakerMetrics
	routeProbes             ProbeMetrics
	recoveryTotals          AIMDRecoveryMetrics
	waitObservers           []*waitObserver
	admission               AdmissionConfig
	admissionStats          AdmissionStats
	nextExpiry              time.Time
	parallel                int
	aimd                    AIMDConfig
	recovery                AIMDRecoveryConfig
	rate                    int
	budget                  bucket
	relative                RelativeBudgets
	credit                  relativeCredit
	suppressed              uint64
	retrySpent, hedgeDenied uint64
	increases, decreases    uint64
	hedges                  HedgeStats
	events                  []Event
}

func (s *managerState) record(e Event) {
	if len(s.events) == 100 {
		s.events = s.events[1:]
	}
	s.events = append(s.events, e)
}

// Each generation keeps its own policy snapshot and transport pools. The
// maps for a source are shared for as long as that IP remains selectable.
// A retired operation can still use a removed source, but it cannot put the
// source back in the current view.
type generation struct {
	*managerState
	cfg     configFile
	rev     string
	retired bool
	pools   map[poolKey]*http.Transport
	routes  map[string]map[string]*routeState // source IP (or "system") -> host
	paths   map[string]policyPath
}

type policyPath struct {
	sources []string
	active  map[string]string         // host -> last successful source
	windows map[string]*sourceWindows // source IP -> per-destination windows
}

func (s *managerState) newGeneration(c configFile, old *generation) *generation {
	g := &generation{
		managerState: s,
		cfg:          c,
		rev:          revision(c),
		pools:        make(map[poolKey]*http.Transport),
		routes:       make(map[string]map[string]*routeState),
		paths:        make(map[string]policyPath),
	}
	for name, p := range c.Policies {
		var path policyPath
		if p.Mode == "system" {
			path.sources = []string{"system"}
		}
		for _, alias := range p.Addresses {
			path.sources = append(path.sources, c.Addresses[alias].IP)
		}
		for _, ip := range path.sources {
			if g.routes[ip] != nil {
				continue
			}
			if old != nil && old.routes[ip] != nil {
				g.routes[ip] = old.routes[ip]
			} else {
				g.routes[ip] = make(map[string]*routeState)
			}
		}
		var prev policyPath
		if old != nil {
			prev = old.paths[name]
		}
		if spec, ok := c.FailureWindows[name]; ok {
			path.windows = make(map[string]*sourceWindows, len(path.sources))
			for _, ip := range path.sources {
				w := prev.windows[ip]
				if w == nil || w.spec != spec {
					w = &sourceWindows{spec: spec, hosts: make(map[string]*failureHistory)}
				}
				path.windows[ip] = w
			}
		}
		// Share late completions for an unchanged path. After a rebind,
		// carry over valid selections without letting old calls undo it.
		if slices.Equal(prev.sources, path.sources) {
			path.active = prev.active
		} else {
			path.active = make(map[string]string)
			for host, ip := range prev.active {
				if slices.Contains(path.sources, ip) {
					path.active[host] = ip
				}
			}
		}
		g.paths[name] = path
	}
	return g
}

// A lease reserves the sole recovery probe for this destination/address.
// Epochs prevent late completions from a previous outage closing a new circuit.
type lease struct {
	route                       *routeState
	epoch                       uint64
	probe                       bool
	dest                        *destination
	limitEpoch                  uint64
	serviceEpoch                uint64
	serviceProbe, serviceDenied bool
}

func (g *generation) pick(d *destination, host, policy string, skip map[string]bool, kind admission) lease {
	g.mu.Lock()
	defer g.mu.Unlock()
	if d.service.blocked(kind != primary) {
		if kind == primary {
			g.rejectService(d)
		}
		return lease{serviceDenied: true}
	}
	now := time.Now()
	for _, addr := range g.paths[policy].sources {
		if skip[addr] {
			continue
		}
		r := g.routes[addr][host]
		probe := r != nil && r.State != "closed"
		if probe && (r.probing || now.Before(r.Until)) {
			continue
		}
		if !g.account(d, kind) {
			return lease{}
		}
		if probe {
			r.State = "half_open"
			r.probing = true
		}
		return g.reserve(d, host, addr)
	}
	return lease{}
}

// reserve records a selected route under the manager lock.
func (g *generation) reserve(d *destination, host, addr string) lease {
	r := g.routes[addr][host]
	if r == nil {
		r = &routeState{Route: Route{Host: host, Address: addr, State: "closed"}}
		g.routes[addr][host] = r
	}
	if r.probing {
		g.routeProbes.start()
	}
	serviceProbe := d.service.reserve()
	if serviceProbe {
		g.serviceTotals.Probes.start()
	}
	return lease{
		route: r, epoch: r.epoch, probe: r.probing,
		dest: d, limitEpoch: d.epoch,
		serviceEpoch: d.serviceEpoch, serviceProbe: serviceProbe,
	}
}

func (g *generation) finish(l lease, policy string, b Breaker, started time.Time, retry bool, result outcome) {
	elapsed := time.Since(started)
	g.mu.Lock()
	defer g.mu.Unlock()
	completed := time.Now()
	now := completed.UTC()
	r := l.route
	if l.probe {
		if r.epoch != l.epoch {
			g.routeProbes.discard()
		} else {
			g.routeProbes.finish(result, result.link, result.reason == "")
		}
	}
	if l.dest.service != nil || l.serviceProbe {
		g.finishService(l, policy, result, completed)
	}
	if result.reason == "canceled" {
		if l.probe && r.epoch == l.epoch {
			r.probing = false
		}
		return
	}
	g.observe(l, result.reason, elapsed, completed)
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
	path := g.paths[policy]
	trip := result.link
	reason := result.reason
	if !l.probe {
		if w := path.windows[r.Address]; w != nil {
			// HTTP statuses and application errors provide no evidence
			// about route health. Neither consumes a window slot.
			trip = (result.link || result.reason == "") && w.observe(r, completed, result.link)
			reason = "failure_rate"
		} else if result.link {
			r.failures++
			trip = r.failures >= b.Failure
		}
	}
	if trip {
		r.recoveries = 0
		r.State = "open"
		r.trips++
		r.epoch++
		if r.opened.IsZero() {
			r.opened = now
		}
		// Bounded exponential cooldown with jitter. Only live traffic probes recovery.
		delay := min(int64(b.MaxCooldown), int64(b.Cooldown)<<min(20, r.trips-1))
		r.Until = now.Add(time.Duration(float64(time.Second) * float64(delay) * (0.9 + 0.1*rand.Float64())))
		event.Reason = "open_" + reason
		g.record(event)
		// A success can complete the minimum sample. Keep its selection.
		if result.reason != "" {
			return
		}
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
	previous := path.active[r.Host]
	// The very first request may already need the backup.
	if previous == "" && len(path.sources) > 1 {
		previous = path.sources[0]
	}
	if previous != "" && previous != r.Address {
		r.Switches++
		g.record(Event{At: now, Host: r.Host, Policy: policy, From: previous, To: r.Address, Reason: "switched"})
	}
	path.active[r.Host] = r.Address
}

// View returns a snapshot that the caller can edit without changing live
// settings. Pass the snapshot's Revision and edited Config to [Manager.Apply].
// Use [Manager.Configuration] for failure windows and AIMD settings and
// [Manager.AdaptiveLimits] for live destination limits.
func (m *Manager) View() View {
	return m.view(nil)
}

func (m *Manager) view(extra *controlView) View {
	v := View{Local: LocalIPs(), Routes: []Route{}, Active: []Target{}, Events: []Event{}}
	// Sample the revision and live data under the same lock as publication.
	m.state.mu.Lock()
	g := m.current.Load()
	g.expireIdle()
	v.Revision = g.rev
	if extra != nil {
		extra.Config = g.cfg
		extra.ServiceCircuits = g.serviceCircuits()
		extra.AdaptiveLimits = g.adaptiveLimits()
		if g.admission != (AdmissionConfig{}) {
			stats := g.stats()
			extra.AdmissionStats = &stats
		}
	}
	v.Suppressed = g.suppressed
	v.Events = append(v.Events, g.events...)
	for name, path := range g.paths {
		for host, addr := range path.active {
			v.Active = append(v.Active, Target{host, name, addr})
		}
	}
	for _, routes := range g.routes {
		for _, r := range routes {
			row := r.Route
			if n := int(min(r.Attempts, 128)); n > 0 {
				samples := r.samples
				slices.Sort(samples[:n])
				row.P95 = samples[(95*n-1)/100]
			}
			v.Routes = append(v.Routes, row)
		}
	}
	m.state.mu.Unlock()
	v.Config = cloneConfig(g.cfg.Config)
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
