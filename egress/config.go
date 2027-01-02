// SPDX-License-Identifier: Apache-2.0

// Package egress manages source address selection, deadlines, retries and
// circuit breakers for outbound HTTP requests. [AIMDConfig] optionally
// adjusts concurrency per destination. [ServiceBreakerConfig] can stop
// calls to a destination returning persistent HTTP errors.
// [AIMDRecoveryConfig] optionally speeds up recovery after overload.
// [AdmissionConfig] can limit
// waiting, shed excess load and expire idle destinations.
//
// Use [Open] to create a manager and [Manager.Apply] to install policies.
// For each operation, call [Manager.Run] with a policy name. Rebuild the
// request with the callback context, call [Do] and close the response body
// before returning. Replays require an explicit opt-in via [Options].
// For operations safe to duplicate concurrently, [RunHedged] can start
// one delayed copy and return the first successful result.
// [RelativeBudgets] optionally limits retries and hedges as independent
// percentages of primary traffic.
//
// [Manager.View] exposes a snapshot of settings and diagnostics. A service
// can optionally expose this state over a Unix socket with [Manager.Listen].
// [Manager.Metrics] aggregates route, admission, AIMD, hedge and budget
// statistics. The separate [telemetry module] exports OpenTelemetry and
// Prometheus metrics without wrapping the HTTP transport.
//
// [telemetry module]: https://pkg.go.dev/github.com/andhash/svcframe-runtime/telemetry
package egress

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/andhash/svcframe-runtime"
)

// Address identifies a local source IP in canonical form, without a port or zone.
type Address struct {
	IP      string `json:"ip"`
	Enabled bool   `json:"enabled"`
}

// Breaker controls when a route opens and how live traffic probes recovery.
// The zero value selects defaults of two failures, two successful probes,
// a 30-second cooldown and a maximum cooldown of 1800 seconds. To override
// the defaults, set all four fields. With a [FailureWindow], the failure
// percentage replaces Failure. Recovery and cooldowns still apply.
type Breaker struct {
	Failure     int `json:"failure_threshold"`
	Recovery    int `json:"recovery_threshold"`
	Cooldown    int `json:"cooldown_seconds"`
	MaxCooldown int `json:"max_cooldown_seconds"`
}

// Policy selects "system" (no address aliases), "fixed" (one alias) or
// "failover" (two or more aliases in priority order). Deadline and Connect
// are milliseconds. Attempts includes the first call.
type Policy struct {
	Mode      string   `json:"mode"`
	Addresses []string `json:"addresses"`
	Deadline  int      `json:"deadline_ms"`
	Connect   int      `json:"connect_timeout_ms"`
	Attempts  int      `json:"max_attempts"`
	Breaker   Breaker  `json:"circuit_breaker"`
}

// Config contains all named addresses and policies for a manager.
// Enabled must be true to use a named policy. Zero values for RetryPerMinute
// and Parallel select 60 retries per minute and 8 concurrent attempts per host.
type Config struct {
	Enabled        bool               `json:"enabled"`
	Addresses      map[string]Address `json:"addresses"`
	Policies       map[string]Policy  `json:"policies"`
	RetryPerMinute int                `json:"retries_per_minute"`
	Parallel       int                `json:"max_parallel_per_host"`
}

// Settings extends [Config] without changing existing Go struct literals or
// legacy JSON. FailureWindows is keyed by policy name. Policies without an
// entry retain the consecutive-failure rule in [Breaker].
type Settings struct {
	Config
	FailureWindows map[string]FailureWindow `json:"failure_windows,omitempty"`
}

// Configuration extends [Settings] with optional adaptive concurrency.
// Zero AIMD keeps fixed limits. [Manager.RelativeBudgets],
// [Manager.Admission], [Manager.ServiceBreaker] and [Manager.AIMDRecovery] expose additional settings.
type Configuration struct {
	Settings
	AIMD AIMDConfig `json:"aimd,omitzero"`
}

// Embedding preserves the v0.4.0 public struct and its positional literals.
type configFile struct {
	Configuration
	RelativeBudgets RelativeBudgets      `json:"relative_budgets,omitzero"`
	Admission       AdmissionConfig      `json:"admission,omitzero"`
	AIMDRecovery    AIMDRecoveryConfig   `json:"aimd_recovery,omitzero"`
	ServiceBreaker  ServiceBreakerConfig `json:"service_breaker,omitzero"`
}

func (s *configFile) validate(local []string) error {
	if err := s.Config.validate(local); err != nil {
		return err
	}
	for name, w := range s.FailureWindows {
		if _, ok := s.Policies[name]; !ok {
			return fmt.Errorf("failure window for unknown policy %q", name)
		}
		if err := w.validate(); err != nil {
			return fmt.Errorf("failure window for %q: %w", name, err)
		}
	}
	if err := s.AIMD.validate(s.Parallel); err != nil {
		return err
	}
	if err := s.RelativeBudgets.validate(); err != nil {
		return err
	}
	if err := s.Admission.validate(); err != nil {
		return err
	}
	if err := s.ServiceBreaker.validate(); err != nil {
		return err
	}
	return s.AIMDRecovery.validate()
}

// LocalIPs enumerates assignable unicast addresses in this service's namespace.
func LocalIPs() []string {
	var ips []string
	interfaces, _ := net.Interfaces()
	for _, i := range interfaces {
		if i.Flags&net.FlagUp == 0 {
			continue
		}
		addrs, _ := i.Addrs()
		for _, a := range addrs {
			p, err := netip.ParsePrefix(a.String())
			if err == nil && (p.Addr().IsGlobalUnicast() || p.Addr().IsLoopback()) {
				ips = append(ips, p.Addr().Unmap().String())
			}
		}
	}
	slices.Sort(ips)
	return slices.Compact(ips)
}

var nameRE = regexp.MustCompile("^[a-z][a-z0-9_-]{0,47}$")

func (c *Config) validate(local []string) error {
	if len(c.Addresses) > 32 || len(c.Policies) > 64 {
		return errors.New("too many policies or addresses")
	}
	if c.RetryPerMinute == 0 {
		c.RetryPerMinute = 60
	}
	if c.Parallel == 0 {
		c.Parallel = 8
	}
	if c.Parallel < 1 || c.Parallel > 128 || c.RetryPerMinute < 1 || c.RetryPerMinute > 3600 {
		return errors.New("invalid request limits")
	}
	seen := map[string]bool{}
	for name, a := range c.Addresses {
		ip, err := netip.ParseAddr(a.IP)
		if !nameRE.MatchString(name) || err != nil || ip.Zone() != "" || ip.Unmap().String() != a.IP || seen[a.IP] || (a.Enabled && local != nil && !slices.Contains(local, a.IP)) {
			return errors.New("invalid, duplicate or unassigned address")
		}
		seen[a.IP] = true
	}
	for name, p := range c.Policies {
		if !nameRE.MatchString(name) {
			return errors.New("invalid policy name")
		}
		switch p.Mode {
		case "system":
			if len(p.Addresses) != 0 {
				return errors.New("system policy takes no addresses")
			}
		case "fixed":
			if len(p.Addresses) != 1 {
				return errors.New("fixed policy needs one address")
			}
		case "failover":
			if len(p.Addresses) < 2 {
				return errors.New("failover needs at least two addresses")
			}
		default:
			return errors.New("unknown mode")
		}
		used := map[string]bool{}
		for _, key := range p.Addresses {
			if used[key] || !c.Addresses[key].Enabled {
				return errors.New("duplicate, unknown or disabled policy address")
			}
			used[key] = true
		}
		if p.Deadline == 0 {
			p.Deadline = 8000
		}
		if p.Connect == 0 {
			p.Connect = min(2000, p.Deadline)
		}
		if p.Attempts == 0 {
			p.Attempts = 1
			if p.Mode == "failover" {
				p.Attempts = 2
			}
		}
		if p.Breaker == (Breaker{}) {
			p.Breaker = Breaker{2, 2, 30, 1800}
		}
		b := p.Breaker
		if p.Deadline < 50 || p.Deadline > 120000 || p.Connect < 10 || p.Connect > p.Deadline || p.Attempts < 1 || p.Attempts > 6 || b.Failure < 1 || b.Failure > 100 || b.Recovery < 1 || b.Recovery > 10 || b.Cooldown < 1 || b.MaxCooldown < b.Cooldown || b.MaxCooldown > 86400 {
			return errors.New("invalid policy thresholds or timeouts")
		}
		c.Policies[name] = p
	}
	return nil
}

// Manager holds outbound policies, connection pools and route health.
// Create one with [Open] and share it across operations. In-flight operations
// retain their policy and pools. Host concurrency and retry budgets are shared
// across configuration revisions.
type Manager struct {
	mu       sync.Mutex // serializes edits, including validation and file I/O
	current  atomic.Pointer[generation]
	path     string
	state    managerState
	used     func() []string
	bindings sync.Locker
}

// ErrConflict indicates that the supplied revision is stale. Read a fresh
// [Manager.View] and reconcile the change before applying it again.
var ErrConflict = errors.New("revision conflict")

// ErrInUse indicates that a change would disable or remove a referenced policy.
var ErrInUse = errors.New("policy still in use")

// ErrPolicy indicates that the requested policy is unavailable or disabled.
var ErrPolicy = errors.New("network policy unavailable")

// Open loads JSON [Configuration] with optional relative_budgets
// ([RelativeBudgets]), admission ([AdmissionConfig]), aimd_recovery
// ([AIMDRecoveryConfig]) and service_breaker ([ServiceBreakerConfig]) from path.
// [Settings] and [Config] files also work.
// A missing file starts with an empty, disabled configuration. An empty
// path keeps settings in memory.
// If supplied, used returns policy names referenced by the application.
// [Manager.Apply] checks those names before publishing a change.
func Open(path string, used func() []string) (*Manager, error) {
	m := &Manager{path: path, used: used}
	var c configFile
	c.Addresses = map[string]Address{}
	c.Policies = map[string]Policy{}
	if path != "" {
		raw, err := os.ReadFile(path)
		if err == nil {
			if err = svcframe.DecodeJSON(bytes.NewReader(raw), &c, 64<<10); err != nil {
				return nil, err
			}
		} else if !os.IsNotExist(err) {
			return nil, err
		}
	}
	// During boot an address may still be coming up. Never silently route an
	// explicitly bound request through the system default in that situation.
	if err := c.validate(nil); err != nil {
		return nil, err
	}
	m.state.hosts = make(map[string]*destination)
	m.state.setLimits(c)
	m.current.Store(m.state.newGeneration(c, nil))
	return m, nil
}

// Has reports whether name is available. The empty name is always accepted
// as an application preference for unmanaged calls. [Manager.Run] still
// requires a named policy.
func (m *Manager) Has(name string) bool {
	if name == "" {
		return true
	}
	if m == nil {
		return false
	}
	g := m.current.Load()
	_, ok := g.cfg.Policies[name]
	return ok && g.cfg.Enabled
}

// Names returns available policy names in sorted order.
func (m *Manager) Names() []string {
	names := []string{}
	if m == nil {
		return names
	}
	g := m.current.Load()
	if g.cfg.Enabled {
		for name := range g.cfg.Policies {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}
func revision(c configFile) string {
	b, _ := json.Marshal(c)
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

// Settings returns the revision, base configuration and failure windows.
// Pass both values to [Manager.ApplySettings] to change windows.
func (m *Manager) Settings() (revision string, settings Settings) {
	rev, c := m.Configuration()
	return rev, c.Settings
}

// Configuration returns the revision, base settings, windows and AIMD.
// [Manager.ApplyConfiguration] preserves recovery, budgets and admission settings.
func (m *Manager) Configuration() (revision string, config Configuration) {
	g := m.current.Load()
	c := g.cfg.Configuration
	c.Config = cloneConfig(c.Config)
	c.FailureWindows = make(map[string]FailureWindow, len(g.cfg.FailureWindows))
	maps.Copy(c.FailureWindows, g.cfg.FailureWindows)
	return g.rev, c
}

// GuardBindings makes Apply acquire the lock used to edit policy references.
// Set once before serving requests. Normal reads and HTTP operations never
// acquire this lock. The used callback must not re-enter it.
func (m *Manager) GuardBindings(lock sync.Locker) { m.bindings = lock }

// Apply replaces the base configuration if rev matches the current revision.
// It retains admission settings, relative budgets, AIMD and surviving windows.
// It validates enabled addresses against [LocalIPs] and checks for policies
// in use. A file-backed manager saves changes before publishing them.
// Routes retain their health and counters while the source IP remains in use.
// New limits apply to queued attempts and account for work already running.
// Changing the retry rate preserves available credit up to the new capacity.
func (m *Manager) Apply(rev string, input Config) error {
	return m.apply(rev, func(c *configFile) { c.replaceConfig(input) })
}

func (c *configFile) replaceConfig(input Config) {
	c.Config = input
	c.FailureWindows = maps.Clone(c.FailureWindows)
	for name := range c.FailureWindows {
		if _, ok := input.Policies[name]; !ok {
			delete(c.FailureWindows, name)
		}
	}
}

// ApplySettings replaces the base configuration and failure windows while
// preserving AIMD, relative budgets and admission settings.
// Remove a policy's window entry to restore consecutive-failure detection.
func (m *Manager) ApplySettings(rev string, input Settings) error {
	return m.apply(rev, func(c *configFile) { c.Settings = input })
}

// ApplyConfiguration replaces the base settings, windows and AIMD atomically
// while preserving recovery, relative budgets and admission settings.
func (m *Manager) ApplyConfiguration(rev string, input Configuration) error {
	return m.apply(rev, func(c *configFile) { c.Configuration = input })
}

// edit replaces fields on a shallow copy. Never mutate shared maps or
// pointers in place. Serialization detaches all fields before validation.
func (m *Manager) apply(rev string, edit func(*configFile)) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	old := m.current.Load()
	if old.rev != rev {
		return ErrConflict
	}
	input := old.cfg
	edit(&input)
	raw, err := json.Marshal(input)
	if err != nil {
		return err
	}
	var c configFile
	if err = json.Unmarshal(raw, &c); err != nil {
		return err
	}
	if err = c.validate(append([]string{}, LocalIPs()...)); err != nil {
		return err
	}
	if m.bindings != nil {
		m.bindings.Lock()
		defer m.bindings.Unlock()
	}
	if m.used != nil {
		for _, name := range m.used() {
			if name != "" {
				if _, ok := c.Policies[name]; !ok || !c.Enabled {
					return ErrInUse
				}
			}
		}
	}
	if revision(c) == old.rev {
		return nil
	}
	raw, _ = json.Marshal(c)
	if len(raw) > 64<<10 {
		return errors.New("configuration too large")
	}
	if m.path != "" {
		f, err := os.CreateTemp(filepath.Dir(m.path), ".egress-*")
		if err != nil {
			return err
		}
		defer os.Remove(f.Name())
		if _, err = f.Write(raw); err == nil {
			err = f.Sync()
		}
		if e := f.Close(); err == nil {
			err = e
		}
		if err != nil {
			return err
		}
		if err = os.Rename(f.Name(), m.path); err != nil {
			return err
		}
	}
	m.state.mu.Lock()
	old.expireIdle()
	next := m.state.newGeneration(c, old)
	m.state.setLimits(c)
	next.record(Event{At: time.Now().UTC(), Reason: "configuration_changed"})
	old.retired = true
	m.current.Store(next)
	m.state.mu.Unlock()
	// Retired generations no longer insert pools. Close outside the state lock.
	for _, t := range old.pools {
		t.CloseIdleConnections()
	}
	return nil
}

func cloneConfig(c Config) Config {
	raw, _ := json.Marshal(c)
	var out Config
	_ = json.Unmarshal(raw, &out)
	return out
}
