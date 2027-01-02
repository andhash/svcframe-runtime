// SPDX-License-Identifier: Apache-2.0

package egress

import "time"

// BudgetMetrics describes the current manager balance for one kind of
// extra attempt. Two fixed budgets share the same tokens. Percent applies
// only to relative budgets. ExhaustedDestinations counts local balances
// below one token, independently of the manager balance.
//
// Spent and Denied count token charges and budget refusals since Open,
// across rule changes and destination expiry. A denial at both levels
// counts once. The legacy fixed budget can charge before waiting for a slot.
type BudgetMetrics struct {
	Relative              bool
	Percent               int
	Capacity              int
	Available             float64
	ExhaustedDestinations int
	Spent                 uint64
	Denied                uint64
}

// Metrics is an aggregate snapshot without destination or policy identifiers.
// Closed, Open and HalfOpen count physical routes. See [Manager.ServiceCircuits]
// for the independent HTTP circuit states.
// InFlight counts occupied host slots, including waits for application slots.
// The three AIMD limits and LimitedDestinations are zero when AIMD is off.
// Increases and Decreases count actual changes from feedback, excluding
// configuration edits and repeated overload at the minimum limit.
type Metrics struct {
	Closed, Open, HalfOpen         int
	InFlight                       int
	AIMDEnabled                    bool
	MinLimit, MaxLimit, TotalLimit int
	LimitedDestinations            int
	Increases, Decreases           uint64
	Hedges                         HedgeStats
	RetryBudget, HedgeBudget       BudgetMetrics
	Admission                      AdmissionConfig
	Load                           AdmissionStats
}

// ProbeMetrics counts half-open attempts. A success may be only one of
// several required to close a circuit. Neutral covers outcomes that provide
// no health signal. Discarded counts probes invalidated by a rule change.
type ProbeMetrics struct {
	InFlight                                                 int
	Started, Succeeded, Failed, Neutral, Canceled, Discarded uint64
}

func (p *ProbeMetrics) start() {
	p.Started++
	p.InFlight++
}

func (p *ProbeMetrics) discard() {
	p.InFlight--
	p.Discarded++
}

func (p *ProbeMetrics) finish(result outcome, failed, success bool) {
	p.InFlight--
	switch {
	case result.reason == "canceled":
		p.Canceled++
	case failed:
		p.Failed++
	case success:
		p.Succeeded++
	default:
		p.Neutral++
	}
}

// ServiceBreakerMetrics aggregates HTTP circuits. Rejected counts operations
// denied before the first attempt. Openings includes failed probes that
// reopen a circuit. Recoveries counts transitions back to closed.
type ServiceBreakerMetrics struct {
	Enabled                                  bool
	Closed, Open, HalfOpen                   int
	Failures, Openings, Rejected, Recoveries uint64
	Probes                                   ProbeMetrics
}

// AIMDRecoveryMetrics describes accelerated recovery. Enabled requires both
// AIMD and recovery. Active counts destinations below their pre-overload
// limit. Accelerating counts those eligible for a lower success threshold.
// CoolingDown includes guards still active after reaching the previous limit.
// Cooldowns counts entries into protection, excluding extensions.
type AIMDRecoveryMetrics struct {
	Enabled                                             bool
	Active, Accelerating, CoolingDown                   int
	Started, AcceleratedIncreases, Cooldowns, Completed uint64
}

// RecoveryMetrics extends [Metrics] without changing its layout. Counters
// span the manager lifetime, including rule changes and idle expiry.
type RecoveryMetrics struct {
	Metrics
	ServiceBreaker ServiceBreakerMetrics
	RouteProbes    ProbeMetrics
	AIMDRecovery   AIMDRecoveryMetrics
}

// Metrics reads a consistent snapshot, including calls to [RunHedged].
// As with [Manager.View], it reclaims expired destinations. It does not
// consume tokens, update refill times or change the configuration revision.
func (m *Manager) Metrics() Metrics {
	return m.MetricsWithRecovery().Metrics
}

// MetricsWithRecovery reads [Manager.Metrics] and recovery data under
// the same lock. It does not advance probe or AIMD recovery state.
func (m *Manager) MetricsWithRecovery() RecoveryMetrics {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	g := m.current.Load()
	g.expireIdle()
	now := time.Now()
	out := RecoveryMetrics{
		ServiceBreaker: g.serviceTotals,
		RouteProbes:    g.routeProbes,
		AIMDRecovery:   g.recoveryTotals,
	}
	out.ServiceBreaker.Enabled = g.serviceBreaker.Enabled
	out.AIMDRecovery.Enabled = g.aimd.Enabled && g.recovery.Enabled
	out.Metrics = Metrics{
		AIMDEnabled: g.aimd.Enabled, Increases: g.increases, Decreases: g.decreases,
		Hedges: g.hedges, Admission: g.admission, Load: g.stats(),
		RetryBudget: BudgetMetrics{Spent: g.retrySpent, Denied: g.suppressed - g.hedgeDenied},
		HedgeBudget: BudgetMetrics{Spent: g.hedges.Started, Denied: g.hedgeDenied},
	}
	fixed := g.budget.balance(now, g.rate)
	out.RetryBudget.setBalance(g.relative.Retry, g.credit.retry, g.rate, fixed)
	out.HedgeBudget.setBalance(g.relative.Hedge, g.credit.hedge, g.rate, fixed)
	for _, d := range g.hosts {
		out.InFlight += d.inFlight
		if d.service != nil {
			switch d.service.State {
			case "closed":
				out.ServiceBreaker.Closed++
			case "open":
				out.ServiceBreaker.Open++
			case "half_open":
				out.ServiceBreaker.HalfOpen++
			}
		}
		if out.AIMDRecovery.Enabled {
			if d.limit < d.recovery.peak {
				out.AIMDRecovery.Active++
			}
			if now.Before(d.recovery.blockedUntil) {
				out.AIMDRecovery.CoolingDown++
			} else if d.limit < d.recovery.midpoint && g.recovery.SuccessThreshold < g.aimd.SuccessThreshold {
				out.AIMDRecovery.Accelerating++
			}
		}
		if g.aimd.Enabled {
			if out.MinLimit == 0 || d.limit < out.MinLimit {
				out.MinLimit = d.limit
			}
			out.MaxLimit = max(out.MaxLimit, d.limit)
			out.TotalLimit += d.limit
			if d.limit < g.parallel {
				out.LimitedDestinations++
			}
		}
		local := d.budget.balance(now, min(g.rate, 10))
		out.RetryBudget.countExhausted(d.credit.retry, local)
		out.HedgeBudget.countExhausted(d.credit.hedge, local)
	}
	for _, routes := range g.routes {
		for _, r := range routes {
			switch r.State {
			case "closed":
				out.Closed++
			case "open":
				out.Open++
			case "half_open":
				out.HalfOpen++
			}
		}
	}
	return out
}

// Refill a copy so collection cannot change future admission decisions.
func (b bucket) balance(now time.Time, rate int) float64 {
	b.refill(now, rate)
	return b.tokens
}

func (b *BudgetMetrics) setBalance(rule *RelativeBudget, credit, rate int, fixed float64) {
	if rule == nil {
		b.Capacity, b.Available = rate, fixed
		return
	}
	b.Relative = true
	b.Percent, b.Capacity = rule.Percent, rule.Burst
	b.Available = float64(credit) / attemptCost
}

func (b *BudgetMetrics) countExhausted(credit int, fixed float64) {
	if (b.Relative && credit < attemptCost) || (!b.Relative && fixed < 1) {
		b.ExhaustedDestinations++
	}
}
