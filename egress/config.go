// SPDX-License-Identifier: Apache-2.0

// Package egress manages outbound HTTP operations independently of the agent.
// A policy is selected per operation. An empty name leaves the caller in control.
package egress

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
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

type Address struct {
	IP      string `json:"ip"`
	Enabled bool   `json:"enabled"`
}
type Breaker struct {
	Failure     int `json:"failure_threshold"`
	Recovery    int `json:"recovery_threshold"`
	Cooldown    int `json:"cooldown_seconds"`
	MaxCooldown int `json:"max_cooldown_seconds"`
}
type Policy struct {
	Mode      string   `json:"mode"`
	Addresses []string `json:"addresses"`
	Deadline  int      `json:"deadline_ms"`
	Connect   int      `json:"connect_timeout_ms"`
	Attempts  int      `json:"max_attempts"`
	Breaker   Breaker  `json:"circuit_breaker"`
}
type Config struct {
	Enabled        bool               `json:"enabled"`
	Addresses      map[string]Address `json:"addresses"`
	Policies       map[string]Policy  `json:"policies"`
	RetryPerMinute int                `json:"retries_per_minute"`
	Parallel       int                `json:"max_parallel_per_host"`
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

// Manager swaps immutable generations. Each operation retains the generation
// it began with, including its pools and settings, until it completes.
type Manager struct {
	mu       sync.Mutex
	current  atomic.Pointer[generation]
	path     string
	used     func() []string
	bindings sync.Locker
}

var ErrConflict = errors.New("revision conflict")
var ErrInUse = errors.New("policy still in use")
var ErrPolicy = errors.New("network policy unavailable")

func Open(path string, used func() []string) (*Manager, error) {
	m := &Manager{path: path, used: used}
	c := Config{Addresses: map[string]Address{}, Policies: map[string]Policy{}}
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
	m.current.Store(newGeneration(c))
	return m, nil
}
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
func revision(c Config) string { b, _ := json.Marshal(c); return fmt.Sprintf("%x", sha256.Sum256(b)) }

// GuardBindings shares the application's source edit lock with Apply.
// Set once before serving requests. Normal reads and HTTP operations never
// acquire this lock. The used callback must not re-enter it.
func (m *Manager) GuardBindings(lock sync.Locker) { m.bindings = lock }

// Apply validates and commits to disk before publishing. The revision prevents
// two browser tabs from silently overwriting one another's changes.
func (m *Manager) Apply(rev string, input Config) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	old := m.current.Load()
	if old.rev != rev {
		return ErrConflict
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return err
	}
	var c Config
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
	next := newGeneration(c)
	old.mu.Lock()
	next.events = slices.Clone(old.events)
	next.record(Event{At: time.Now().UTC(), Reason: "configuration_changed"})
	old.retired = true
	m.current.Store(next)
	for _, t := range old.pools {
		t.CloseIdleConnections()
	}
	old.mu.Unlock()
	return nil
}

func cloneConfig(c Config) Config {
	raw, _ := json.Marshal(c)
	var out Config
	_ = json.Unmarshal(raw, &out)
	return out
}
