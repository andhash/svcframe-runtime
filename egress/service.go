// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"time"
)

// ErrServiceOpen indicates that the destination's HTTP circuit is open or
// its only probe is busy. [ErrOpen] is reserved for unavailable routes.
var ErrServiceOpen = errors.New("outbound service circuit open")

// ServiceBreakerConfig enables one HTTP circuit per destination (host and
// port), shared by all policies and source IPs in a manager. It is disabled
// by default. Each managed [Do] returning 5xx counts as a failure, even if
// the callback accepts the response. A successful 2xx callback counts as
// a success. Include408 and Include429 opt in to additional failure codes.
// Cancellations and attempts without HTTP responses are neutral. A service trip never rotates IPs.
type ServiceBreakerConfig struct {
	Enabled bool `json:"enabled"`
	// FailureThreshold defaults to 5 consecutive eligible failures (1..10000).
	FailureThreshold int `json:"failure_threshold"`
	// RecoveryThreshold defaults to 1 successful probe (1..100).
	RecoveryThreshold int `json:"recovery_threshold"`
	// CooldownMS defaults to 1000 (1..86400000). Failed probes double it.
	CooldownMS int `json:"cooldown_ms"`
	// MaxCooldownMS caps backoff and Retry-After. Defaults to the larger
	// of 30000 and CooldownMS, with an upper bound of 86400000.
	MaxCooldownMS int `json:"max_cooldown_ms"`
	// JitterPercent (0..50) shortens each pause by a random fraction
	// up to this percentage to avoid synchronized probes. Zero keeps a
	// fixed schedule. The capped Retry-After still sets a lower bound.
	JitterPercent int  `json:"jitter_percent,omitempty"`
	Include408    bool `json:"include_408,omitempty"`
	Include429    bool `json:"include_429,omitempty"`
	// A nonzero Window replaces FailureThreshold with a failure rate.
	// The same sample and age bounds as [FailureWindow] apply.
	Window FailureWindow `json:"window,omitzero"`
}

func (c *ServiceBreakerConfig) validate() error {
	if !c.Enabled {
		*c = ServiceBreakerConfig{}
		return nil
	}
	if c.FailureThreshold == 0 {
		c.FailureThreshold = 5
	}
	if c.RecoveryThreshold == 0 {
		c.RecoveryThreshold = 1
	}
	if c.CooldownMS == 0 {
		c.CooldownMS = 1000
	}
	if c.MaxCooldownMS == 0 {
		c.MaxCooldownMS = max(30000, c.CooldownMS)
	}
	if c.FailureThreshold < 1 || c.FailureThreshold > 10000 || c.RecoveryThreshold < 1 || c.RecoveryThreshold > 100 {
		return errors.New("invalid service_breaker thresholds")
	}
	if c.CooldownMS < 1 || c.MaxCooldownMS < c.CooldownMS || c.MaxCooldownMS > 86400000 {
		return errors.New("invalid service_breaker cooldown")
	}
	if c.JitterPercent < 0 || c.JitterPercent > 50 {
		return errors.New("invalid service_breaker jitter_percent")
	}
	if c.Window != (FailureWindow{}) {
		if err := c.Window.validate(); err != nil {
			return fmt.Errorf("service_breaker window: %w", err)
		}
	}
	return nil
}

// ServiceBreaker returns the current revision and HTTP circuit settings.
func (m *Manager) ServiceBreaker() (revision string, config ServiceBreakerConfig) {
	g := m.current.Load()
	return g.rev, g.cfg.ServiceBreaker
}

// ApplyServiceBreaker replaces the HTTP circuit settings. A change to the
// rule resets service circuits only. Existing slot and retry waits remain
// interruptible by the next opening. Unrelated updates preserve circuit state.
// Pass ServiceBreakerConfig{} to disable the feature.
func (m *Manager) ApplyServiceBreaker(rev string, input ServiceBreakerConfig) error {
	return m.apply(rev, func(c *configFile) { c.ServiceBreaker = input })
}

// ServiceCircuit describes one destination's HTTP health. State is "closed",
// "open" or "half_open". Until is the earliest next probe time. The counters
// span the lifetime of the destination under the current rule. Rejected
// counts operations refused before their first attempt.
type ServiceCircuit struct {
	Host       string    `json:"host"`
	State      string    `json:"state"`
	Until      time.Time `json:"retry_at,omitzero"`
	Probing    bool      `json:"probing"`
	Openings   uint64    `json:"openings"`
	Probes     uint64    `json:"probes"`
	Rejected   uint64    `json:"rejected"`
	Failures   uint64    `json:"failures"`
	LastStatus int       `json:"last_failure_status,omitempty"`
}

// ServiceCircuits returns live HTTP circuits sorted by destination, or nil
// when disabled. It does not include paths, headers or query parameters.
func (m *Manager) ServiceCircuits() []ServiceCircuit {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	m.current.Load().expireIdle()
	return m.state.serviceCircuits()
}

func (s *managerState) serviceCircuits() []ServiceCircuit {
	if !s.serviceBreaker.Enabled {
		return nil
	}
	out := make([]ServiceCircuit, 0, len(s.hosts))
	for _, d := range s.hosts {
		out = append(out, d.service.ServiceCircuit)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Host < out[j].Host })
	return out
}

// All fields are protected by managerState.mu.
type serviceState struct {
	ServiceCircuit
	failures, recoveries int
	backoff              time.Duration
	opened               time.Time
	history              failureHistory
}

func newService(host string, enabled bool) *serviceState {
	if !enabled {
		return nil
	}
	return &serviceState{ServiceCircuit: ServiceCircuit{Host: host, State: "closed"}}
}

// Waits belong to the destination, even when the circuit is disabled at
// admission. Keep one signal across rule replacements. Allocate it only
// when an operation may wait. The caller holds managerState.mu.
func (d *destination) tripSignal() <-chan struct{} {
	if d.serviceTrip == nil {
		d.serviceTrip = make(chan struct{})
	}
	return d.serviceTrip
}

func (s *serviceState) blocked(retry bool) bool {
	return s != nil && s.State != "closed" && (retry || s.Probing || time.Now().Before(s.Until))
}

func (s *serviceState) reserve() bool {
	if s == nil || s.State == "closed" {
		return false
	}
	s.State = "half_open"
	s.Probing = true
	s.Probes++
	return true
}

func (m *managerState) rejectService(d *destination) {
	m.serviceTotals.Rejected++
	if d.service != nil {
		d.service.Rejected++
	}
}

// Complete the HTTP circuit separately from both AIMD and the route epoch.
func (m *managerState) finishService(l lease, policy string, result outcome, now time.Time) {
	s := l.dest.service
	if s == nil || l.serviceEpoch != l.dest.serviceEpoch {
		if l.serviceProbe {
			m.serviceTotals.Probes.discard()
		}
		return
	}
	s.Probing = false
	c := m.serviceBreaker
	status := result.status
	failed := status >= 500 && status <= 599 || status == 408 && c.Include408 || status == 429 && c.Include429
	success := status >= 200 && status < 300 && result.reason == ""
	if l.serviceProbe {
		m.serviceTotals.Probes.finish(result, failed, success)
	}
	if result.reason == "canceled" || !failed && !success {
		return
	}
	if failed {
		s.Failures++
		m.serviceTotals.Failures++
		s.LastStatus = status
	}
	if !l.serviceProbe {
		if c.Window != (FailureWindow{}) {
			if !s.history.add(c.Window, now, failed) {
				return
			}
		} else {
			if success {
				s.failures = 0
				return
			}
			s.failures++
			if s.failures < c.FailureThreshold {
				return
			}
		}
	} else if success {
		s.recoveries++
		if s.recoveries < c.RecoveryThreshold {
			return
		}
		m.serviceTotals.Recoveries++
		s.State = "closed"
		s.Until = time.Time{}
		s.backoff = 0
		m.record(Event{At: now.UTC(), Host: s.Host, Policy: policy, Reason: "service_recovered", Duration: now.Sub(s.opened).Milliseconds()})
		return
	}

	if s.State == "closed" {
		s.opened = now
	}
	s.State = "open"
	s.Openings++
	m.serviceTotals.Openings++
	s.failures, s.recoveries = 0, 0
	s.history = failureHistory{}
	capDelay := time.Duration(c.MaxCooldownMS) * time.Millisecond
	s.backoff = min(capDelay, max(time.Duration(c.CooldownMS)*time.Millisecond, 2*s.backoff))
	delay := s.backoff
	if c.JitterPercent > 0 {
		// Jitter the scheduled delay, never the next exponential step.
		delay -= time.Duration(rand.Int64N(int64(delay)*int64(c.JitterPercent)/100 + 1))
	}
	if failed {
		delay = min(capDelay, max(delay, result.delay))
	}
	s.Until = now.Add(delay).UTC()
	d := l.dest
	d.serviceEpoch++
	if d.serviceTrip != nil {
		close(d.serviceTrip)
		d.serviceTrip = nil
	}
	m.record(Event{At: now.UTC(), Host: s.Host, Policy: policy, Reason: "service_open"})
}
