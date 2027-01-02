// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"errors"
	"sort"
	"time"
)

// AIMDConfig enables additive increase and multiplicative decrease for
// each destination. Policies and source addresses share one limit per
// host and port. The limit starts at [Config.Parallel], the hard ceiling.
//
// Every SuccessThreshold successful attempts increase the limit by one.
// HTTP 408, 429, 503 and 504, connect and response timeouts, and successes
// slower than TargetLatencyMS reduce the limit by DecreasePercent, rounding
// the result down. The first reduction discards feedback from other attempts
// already running. All other outcomes are neutral. [AIMDRecoveryConfig]
// can temporarily lower the success threshold after a reduction.
type AIMDConfig struct {
	Enabled bool `json:"enabled"`
	// MinLimit is the floor, from 1 (default) through Config.Parallel.
	MinLimit int `json:"min_limit"`
	// SuccessThreshold defaults to 10 and accepts 1 through 10000.
	SuccessThreshold int `json:"success_threshold"`
	// DecreasePercent defaults to 50 and accepts 1 through 99.
	DecreasePercent int `json:"decrease_percent"`
	// TargetLatencyMS optionally bounds successful callback time in
	// milliseconds (1 through 120000). Zero disables latency feedback.
	TargetLatencyMS int `json:"target_latency_ms,omitempty"`
}

func (a *AIMDConfig) validate(maxLimit int) error {
	if !a.Enabled {
		*a = AIMDConfig{}
		return nil
	}
	if a.MinLimit == 0 {
		a.MinLimit = 1
	}
	if a.SuccessThreshold == 0 {
		a.SuccessThreshold = 10
	}
	if a.DecreasePercent == 0 {
		a.DecreasePercent = 50
	}
	if a.MinLimit < 1 || a.MinLimit > maxLimit {
		return errors.New("aimd min_limit must be between 1 and max_parallel_per_host")
	}
	if a.SuccessThreshold < 1 || a.SuccessThreshold > 10000 {
		return errors.New("invalid aimd success_threshold")
	}
	if a.DecreasePercent < 1 || a.DecreasePercent > 99 {
		return errors.New("invalid aimd decrease_percent")
	}
	if a.TargetLatencyMS < 0 || a.TargetLatencyMS > 120000 {
		return errors.New("invalid aimd target_latency_ms")
	}
	return nil
}

// Apply feedback before releasing the slot. A fast success must never
// mask overload reported shortly afterwards by a slower attempt.
func (s *managerState) observe(l lease, reason string, elapsed time.Duration, now time.Time) {
	a, d := s.aimd, l.dest
	if !a.Enabled || d.epoch != l.limitEpoch {
		return
	}
	switch reason {
	case "":
		if a.TargetLatencyMS > 0 && elapsed > time.Duration(a.TargetLatencyMS)*time.Millisecond {
			break
		}
		if d.limit == s.parallel {
			return
		}
		threshold := a.SuccessThreshold
		if s.recovery.Enabled {
			threshold = d.recovery.threshold(d.limit, threshold, s.recovery.SuccessThreshold, now)
		}
		d.successes++
		if d.successes >= threshold {
			d.successes = 0
			d.limit++
			if s.recovery.Enabled {
				if threshold < a.SuccessThreshold {
					s.recoveryTotals.AcceleratedIncreases++
				}
				if d.limit == d.recovery.peak {
					s.recoveryTotals.Completed++
				}
				d.recovery.increased(d.limit)
			}
			s.increases++
			// Reserve the new slot for a waiter before unlocking.
			s.admit(d)
		}
		return
	case "http_408", "http_429", "http_503", "http_504", "connect_timeout", "response_timeout":
	default:
		return
	}
	previous := d.limit
	d.limit = max(a.MinLimit, d.limit*(100-a.DecreasePercent)/100)
	if s.recovery.Enabled {
		if d.limit < previous && previous >= d.recovery.peak {
			s.recoveryTotals.Started++
		}
		if d.recovery.progress && !now.Before(d.recovery.blockedUntil) {
			s.recoveryTotals.Cooldowns++
		}
		d.recovery.overload(previous, d.limit, now, s.recovery.CooldownMS)
	}
	if d.limit < previous {
		s.decreases++
	}
	d.successes = 0
	d.epoch++
}

// AdaptiveLimit describes one destination. InFlight can exceed Limit while
// previously admitted attempts drain. Waiting counts the host's FIFO queue.
type AdaptiveLimit struct {
	Host     string `json:"host"`
	Limit    int    `json:"limit"`
	InFlight int    `json:"in_flight"`
	Waiting  int    `json:"waiting"`
}

// AdaptiveLimits returns a snapshot sorted by host and port, or nil when
// AIMD is disabled. Changes to live limits do not change the revision.
func (m *Manager) AdaptiveLimits() []AdaptiveLimit {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	m.current.Load().expireIdle()
	return m.state.adaptiveLimits()
}

func (s *managerState) adaptiveLimits() []AdaptiveLimit {
	if !s.aimd.Enabled {
		return nil
	}
	limits := make([]AdaptiveLimit, 0, len(s.hosts))
	for host, d := range s.hosts {
		limits = append(limits, AdaptiveLimit{Host: host, Limit: d.limit, InFlight: d.inFlight, Waiting: d.waiters.Len()})
	}
	sort.Slice(limits, func(i, j int) bool { return limits[i].Host < limits[j].Host })
	return limits
}
