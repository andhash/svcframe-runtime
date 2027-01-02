// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"errors"
	"time"
)

// AIMDRecoveryConfig accelerates the first half of a destination's return
// to its pre-overload limit. It is opt-in and only active with [AIMDConfig].
// The zero value keeps ordinary additive increase. Decreases never change.
//
// After a reduction, successful attempts can restore one slot at a time
// up to the midpoint between the reduced and pre-overload limits (rounded
// down). Further reductions retain the original limit until it is regained.
// Overload after progress suspends acceleration, including at the floor.
// Sustained overload without any success does not delay the first recovery.
type AIMDRecoveryConfig struct {
	Enabled bool `json:"enabled"`
	// SuccessThreshold defaults to 2 (1..10000). The ordinary AIMD
	// threshold always wins if it is lower.
	SuccessThreshold int `json:"success_threshold"`
	// CooldownMS defaults to 1000 (1..120000). During this interval
	// growth uses the ordinary threshold. Further overload restarts it.
	CooldownMS int `json:"cooldown_ms"`
}

func (c *AIMDRecoveryConfig) validate() error {
	if !c.Enabled {
		*c = AIMDRecoveryConfig{}
		return nil
	}
	if c.SuccessThreshold == 0 {
		c.SuccessThreshold = 2
	}
	if c.CooldownMS == 0 {
		c.CooldownMS = 1000
	}
	if c.SuccessThreshold < 1 || c.SuccessThreshold > 10000 {
		return errors.New("invalid aimd_recovery success_threshold")
	}
	if c.CooldownMS < 1 || c.CooldownMS > 120000 {
		return errors.New("invalid aimd_recovery cooldown_ms")
	}
	return nil
}

// AIMDRecovery returns the manager revision and optional recovery settings.
// These settings are retained while AIMD is disabled.
func (m *Manager) AIMDRecovery() (revision string, config AIMDRecoveryConfig) {
	g := m.current.Load()
	return g.rev, g.cfg.AIMDRecovery
}

// ApplyAIMDRecovery replaces the recovery settings. An actual change
// preserves learned limits but clears partial credit and recovery history.
// Pass AIMDRecoveryConfig{} to restore ordinary AIMD.
func (m *Manager) ApplyAIMDRecovery(rev string, input AIMDRecoveryConfig) error {
	return m.apply(rev, func(c *configFile) { c.AIMDRecovery = input })
}

// Protected by managerState.mu. No goroutine or timer per host. A run of
// overloads without progress belongs to the same outage, even at MinLimit.
type recoveryState struct {
	peak, midpoint int
	progress       bool
	blockedUntil   time.Time
}

func (r *recoveryState) overload(previous, reduced int, now time.Time, cooldownMS int) {
	if r.progress || now.Before(r.blockedUntil) {
		r.blockedUntil = now.Add(time.Duration(cooldownMS) * time.Millisecond)
	}
	r.progress = false
	r.peak = max(r.peak, previous)
	r.midpoint = (r.peak + reduced) / 2
}

func (r *recoveryState) threshold(limit, ordinary, fast int, now time.Time) int {
	if limit < r.peak {
		r.progress = true
	}
	if limit < r.midpoint && !now.Before(r.blockedUntil) {
		return min(ordinary, fast)
	}
	return ordinary
}

func (r *recoveryState) increased(limit int) {
	if limit >= r.peak {
		// Keep any active cooldown even if normal growth reaches the peak.
		r.peak, r.midpoint, r.progress = 0, 0, false
	}
}
