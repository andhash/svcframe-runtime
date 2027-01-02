// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"errors"
	"fmt"
	"time"
)

// AdmissionConfig controls local overload and idle destination retention.
// Zero values keep the original deadline-only FIFO and disable eviction.
// All policies share the limits for a destination (hostname and port).
type AdmissionConfig struct {
	// MaxQueued bounds total FIFO waiters across all destinations (1..1000000).
	MaxQueued int `json:"max_queued,omitempty"`
	// MaxQueuedPerHost bounds one destination's FIFO (1..1000000).
	MaxQueuedPerHost int `json:"max_queued_per_host,omitempty"`
	// MaxQueueWaitMS limits each attempt's combined wait for a destination
	// and Options.Slots (1..120000 ms). Earlier caller or policy deadlines win.
	MaxQueueWaitMS int `json:"max_queue_wait_ms,omitempty"`
	// ShedWhenBusy rejects attempts that cannot acquire both slots immediately.
	// Leave the three queue limits at zero in this mode.
	ShedWhenBusy bool `json:"shed_when_busy,omitempty"`
	// IdleTTLSeconds expires idle destinations on access (1..604800 seconds).
	// An operation keeps its destination alive even during retry delays.
	IdleTTLSeconds int `json:"idle_ttl_seconds,omitempty"`
}

// ErrOverloaded identifies a local [ErrQueueFull] or [ErrQueueTimeout]
// via errors.Is. Neither signals an upstream or route failure.
var ErrOverloaded = errors.New("egress overloaded")

// ErrQueueFull indicates that the FIFO is full or waiting is disabled.
var ErrQueueFull = fmt.Errorf("%w: no queue capacity", ErrOverloaded)

// ErrQueueTimeout indicates that the configured slot wait elapsed.
var ErrQueueTimeout = fmt.Errorf("%w: queue wait expired", ErrOverloaded)

// AdmissionStats reports current destination and FIFO counts and cumulative
// shedding and eviction counters since the manager was opened.
type AdmissionStats struct {
	Destinations int    `json:"destinations"`
	Waiting      int    `json:"waiting"`
	Rejected     uint64 `json:"rejected"`
	TimedOut     uint64 `json:"timed_out"`
	Evicted      uint64 `json:"evicted"`
}

func (a AdmissionConfig) validate() error {
	switch {
	case a.MaxQueued < 0 || a.MaxQueued > 1000000 || a.MaxQueuedPerHost < 0 || a.MaxQueuedPerHost > 1000000:
		return errors.New("admission queue limits must be 0..1000000")
	case a.MaxQueueWaitMS < 0 || a.MaxQueueWaitMS > 120000:
		return errors.New("admission max_queue_wait_ms must be 0..120000")
	case a.IdleTTLSeconds < 0 || a.IdleTTLSeconds > 604800:
		return errors.New("admission idle_ttl_seconds must be 0..604800")
	case a.ShedWhenBusy && (a.MaxQueued != 0 || a.MaxQueuedPerHost != 0 || a.MaxQueueWaitMS != 0):
		return errors.New("shed_when_busy cannot be combined with queue limits")
	}
	return nil
}

func (a AdmissionConfig) limitsWait() bool {
	return a.ShedWhenBusy || a.MaxQueued > 0 || a.MaxQueuedPerHost > 0 || a.MaxQueueWaitMS > 0
}

// Admission returns the current revision and an editable admission configuration.
func (m *Manager) Admission() (revision string, config AdmissionConfig) {
	g := m.current.Load()
	return g.rev, g.cfg.Admission
}

// ApplyAdmission replaces the admission configuration using the same revision
// and persistence checks as [Manager.Apply]. Queued attempts retain their
// existing wait deadlines and FIFO positions. Zero restores legacy behavior.
func (m *Manager) ApplyAdmission(rev string, input AdmissionConfig) error {
	return m.apply(rev, func(c *configFile) { c.Admission = input })
}

// AdmissionStats returns a snapshot after reclaiming expired destinations.
func (m *Manager) AdmissionStats() AdmissionStats {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	g := m.current.Load()
	g.expireIdle()
	return g.stats()
}

func (s *managerState) stats() AdmissionStats {
	v := s.admissionStats
	v.Destinations = len(s.hosts)
	return v
}

// The state lock protects idle timestamps and references across generations.
// Start the clock for existing idle destinations when enabling expiration.
func (s *managerState) setAdmission(a AdmissionConfig) {
	old := s.admission.IdleTTLSeconds
	s.admission = a
	if old == a.IdleTTLSeconds {
		return
	}
	s.nextExpiry = time.Time{}
	if a.IdleTTLSeconds == 0 {
		return
	}
	now := time.Now()
	for _, d := range s.hosts {
		if d.users != 0 {
			continue
		}
		if old == 0 {
			d.idleSince = now
		}
		s.schedule(d.idleSince.Add(time.Duration(a.IdleTTLSeconds) * time.Second))
	}
}

func (s *managerState) schedule(at time.Time) {
	if s.nextExpiry.IsZero() || at.Before(s.nextExpiry) {
		s.nextExpiry = at
	}
}

func (s *managerState) unpin(d *destination) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d.users--
	if ttl := s.admission.IdleTTLSeconds; d.users == 0 && ttl > 0 {
		d.idleSince = time.Now()
		s.schedule(d.idleSince.Add(time.Duration(ttl) * time.Second))
	}
}

// Call only on the current generation under the state lock. The earliest
// possible expiry avoids a full scan on each request. No background timer
// or manager Close is needed.
func (g *generation) expireIdle() {
	if g.nextExpiry.IsZero() {
		return
	}
	now := time.Now()
	if now.Before(g.nextExpiry) {
		return
	}
	g.nextExpiry = time.Time{}
	ttl := time.Duration(g.admission.IdleTTLSeconds) * time.Second
	for host, d := range g.hosts {
		if d.users != 0 {
			continue
		}
		expires := d.idleSince.Add(ttl)
		if !expires.After(now) {
			// Eviction must not shorten a circuit's active cooldown.
			if d.service != nil && d.service.Until.After(expires) {
				expires = d.service.Until
			}
			for _, routes := range g.routes {
				if r := routes[host]; r != nil && r.Until.After(expires) {
					expires = r.Until
				}
			}
		}
		if expires.After(now) {
			g.schedule(expires)
			continue
		}
		delete(g.hosts, host)
		for _, routes := range g.routes {
			delete(routes, host)
		}
		for _, path := range g.paths {
			delete(path.active, host)
			for _, w := range path.windows {
				delete(w.hosts, host)
			}
		}
		g.admissionStats.Evicted++
	}
}
