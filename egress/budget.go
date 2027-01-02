// SPDX-License-Identifier: Apache-2.0

package egress

import "fmt"

// RelativeBudget earns Percent hundredths of an extra attempt per admitted
// primary attempt. The balance starts empty and caps at Burst whole attempts.
// Both the manager and the destination must have one whole attempt available.
// Retries and hedges never earn credit.
type RelativeBudget struct {
	// Percent ranges from 0 to 100. Zero blocks this kind of extra attempt.
	Percent int `json:"percent"`
	// Burst limits saved credit, from 1 to 3600. Zero selects 10.
	Burst int `json:"burst"`
}

// RelativeBudgets sets separate traffic-based budgets for sequential retries
// and concurrent hedges. A nil rule keeps that kind on the shared time-based
// budget from [Config.RetryPerMinute]. Both nil restore the original behavior.
type RelativeBudgets struct {
	Retry *RelativeBudget `json:"retry,omitempty"`
	Hedge *RelativeBudget `json:"hedge,omitempty"`
}

func (b *RelativeBudget) validate(kind string) error {
	if b == nil {
		return nil
	}
	if b.Percent < 0 || b.Percent > 100 || b.Burst < 0 || b.Burst > 3600 {
		return fmt.Errorf("invalid %s relative budget: percent must be 0..100 and burst 0..3600", kind)
	}
	if b.Burst == 0 {
		b.Burst = 10
	}
	return nil
}

func (b RelativeBudgets) validate() error {
	if err := b.Retry.validate("retry"); err != nil {
		return err
	}
	return b.Hedge.validate("hedge")
}

// Configurations are deep copies. Equal rules need no updates to live hosts.
func (b *RelativeBudget) equal(other *RelativeBudget) bool {
	return b == other || b != nil && other != nil && *b == *other
}

// RelativeBudgets returns an editable snapshot and the configuration revision.
// The revision covers all settings, excluding live balances.
func (m *Manager) RelativeBudgets() (revision string, budgets RelativeBudgets) {
	g := m.current.Load()
	b := g.cfg.RelativeBudgets
	if b.Retry != nil {
		r := *b.Retry
		b.Retry = &r
	}
	if b.Hedge != nil {
		h := *b.Hedge
		b.Hedge = &h
	}
	return g.rev, b
}

// ApplyRelativeBudgets replaces both rules with the same revision and
// persistence checks as [Manager.Apply]. Existing credit is capped at the
// new burst. Removing a rule or setting Percent to zero clears its credit.
func (m *Manager) ApplyRelativeBudgets(rev string, input RelativeBudgets) error {
	return m.apply(rev, func(c *configFile) { c.RelativeBudgets = input })
}

// Work in hundredths to keep percentage boundaries exact. Balances are
// bounded by 360000 and protected by the same lock as route admission.
const attemptCost = 100

type relativeCredit struct {
	retry, hedge int
}

func (b *RelativeBudget) capCredit(balance int) int {
	if b == nil || b.Percent == 0 {
		return 0
	}
	return min(balance, b.Burst*attemptCost)
}

func (c *relativeCredit) resize(b RelativeBudgets) {
	c.retry = b.Retry.capCredit(c.retry)
	c.hedge = b.Hedge.capCredit(c.hedge)
}

func (c *relativeCredit) earn(b RelativeBudgets) {
	if b.Retry != nil {
		c.retry = b.Retry.capCredit(c.retry + b.Retry.Percent)
	}
	if b.Hedge != nil {
		c.hedge = b.Hedge.capCredit(c.hedge + b.Hedge.Percent)
	}
}

func (s *managerState) checkRelative(global, host int) bool {
	if global < attemptCost || host < attemptCost {
		s.suppressed++
		return false
	}
	return true
}

func (s *managerState) spendRelative(global, host *int) bool {
	if !s.checkRelative(*global, *host) {
		return false
	}
	*global -= attemptCost
	*host -= attemptCost
	return true
}

func (s *managerState) spendHedge(d *destination) bool {
	var ok bool
	if s.relative.Hedge == nil {
		ok = s.spendFixed(d)
	} else {
		ok = s.spendRelative(&s.credit.hedge, &d.credit.hedge)
	}
	if !ok {
		s.hedgeDenied++
	}
	return ok
}

func (s *managerState) spendRetry(d *destination) bool {
	var ok bool
	if s.relative.Retry == nil {
		ok = s.spendFixed(d)
	} else {
		ok = s.spendRelative(&s.credit.retry, &d.credit.retry)
	}
	if ok {
		s.retrySpent++
	}
	return ok
}

type admission uint8

const (
	primary admission = iota
	prepaidRetry
	pendingRetry
	deniedRetry
)

// Skip backoff if either balance is insufficient. The wait reserves no
// tokens. After it, prepareRetry checks the current rules and balances.
func (s *managerState) allowRetryWait(d *destination) (<-chan struct{}, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if d.service.blocked(true) {
		return nil, false
	}
	if s.relative.Retry == nil {
		if !s.checkFixed(d) {
			return nil, false
		}
	} else if !s.checkRelative(s.credit.retry, d.credit.retry) {
		return nil, false
	}
	return d.tripSignal(), true
}

// Preserve the legacy fixed charge before queueing unless admission
// controls or HTTP circuits are active. Defer the debit in those modes
// and for relative budgets so rejected attempts cannot consume credit. The caller holds mu.
func (s *managerState) prepareRetry(d *destination) admission {
	if s.relative.Retry == nil {
		if s.admission.limitsWait() || d.service != nil {
			if s.checkFixed(d) {
				return pendingRetry
			}
			return deniedRetry
		}
		if s.spendRetry(d) {
			return prepaidRetry
		}
		return deniedRetry
	}
	if !s.checkRelative(s.credit.retry, d.credit.retry) {
		return deniedRetry
	}
	return pendingRetry
}

// Called under the manager lock when a route and both slots are available.
func (s *managerState) account(d *destination, kind admission) bool {
	switch kind {
	case primary:
		s.credit.earn(s.relative)
		d.credit.earn(s.relative)
		return true
	case pendingRetry:
		// The rule may have changed while queued.
		return s.spendRetry(d)
	}
	return kind == prepaidRetry
}
