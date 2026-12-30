// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"container/list"
	"context"
	"time"
)

// The manager's mutex protects each destination. A queued attempt owns
// a slot as soon as its ready channel is closed, even before it resumes.
type destination struct {
	limit     int
	successes int
	epoch     uint64
	inFlight  int
	waiters   list.List // FIFO of chan struct{}
	budget    bucket
	credit    relativeCredit
}

func (d *destination) admit() {
	for d.inFlight < d.limit && d.waiters.Len() > 0 {
		ready := d.waiters.Remove(d.waiters.Front()).(chan struct{})
		d.inFlight++
		close(ready)
	}
}

func (s *managerState) acquire(ctx context.Context, d *destination) error {
	s.mu.Lock()
	if d.inFlight < d.limit {
		d.inFlight++
		s.mu.Unlock()
		return nil
	}
	ready := make(chan struct{})
	waiter := d.waiters.PushBack(ready)
	s.mu.Unlock()

	select {
	case <-ready:
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		defer s.mu.Unlock()
		select {
		case <-ready:
			// Cancellation raced with a grant. Pass the slot on.
			d.inFlight--
			d.admit()
		default:
			d.waiters.Remove(waiter)
		}
		return ctx.Err()
	}
}

func (s *managerState) release(d *destination) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d.inFlight--
	d.admit()
}

func (s *managerState) releaseSlots(d *destination, slots chan struct{}) {
	s.release(d)
	if slots != nil {
		<-slots
	}
}

type bucket struct {
	tokens float64
	last   time.Time
}

func (b *bucket) refill(now time.Time, rate int) {
	capacity := float64(rate)
	if b.last.IsZero() {
		b.tokens = capacity
	} else {
		b.tokens = min(capacity, b.tokens+now.Sub(b.last).Minutes()*capacity)
	}
	b.last = now
}

// Account for elapsed time at the previous rate. Raising a limit must not
// grant a new burst, and lowering it caps any accumulated credit.
func (b *bucket) resize(now time.Time, oldRate, newRate int) {
	if b.last.IsZero() || oldRate == newRate {
		return
	}
	b.refill(now, oldRate)
	b.tokens = min(b.tokens, float64(newRate))
}

func (s *managerState) setLimits(c configFile) {
	changed := c.Parallel != s.parallel || c.AIMD != s.aimd
	if c.RetryPerMinute == s.rate && !changed &&
		s.relative.Retry.equal(c.RelativeBudgets.Retry) && s.relative.Hedge.equal(c.RelativeBudgets.Hedge) {
		return
	}
	now := time.Now()
	s.relative = c.RelativeBudgets
	s.credit.resize(s.relative)
	s.budget.resize(now, s.rate, c.RetryPerMinute)
	for _, d := range s.hosts {
		d.credit.resize(s.relative)
		d.budget.resize(now, min(s.rate, 10), min(c.RetryPerMinute, 10))
		if changed {
			// A new ceiling bounds a learned limit without erasing it.
			if s.aimd.Enabled && c.AIMD.Enabled {
				d.limit = max(c.AIMD.MinLimit, min(d.limit, c.Parallel))
			} else {
				d.limit = c.Parallel
			}
			d.epoch++
			d.successes = 0
			d.admit()
		}
	}
	s.rate = c.RetryPerMinute
	s.parallel = c.Parallel
	s.aimd = c.AIMD
}

func (s *managerState) target(host string) *destination {
	s.mu.Lock()
	defer s.mu.Unlock()
	if d := s.hosts[host]; d != nil {
		return d
	}
	// User-defined provider URLs must not create an unbounded metrics map.
	if len(s.hosts) >= 512 {
		return nil
	}
	d := &destination{limit: s.parallel}
	s.hosts[host] = d
	return d
}

// The caller holds mu. Refill both buckets without spending a token.
func (s *managerState) checkFixed(d *destination) bool {
	now := time.Now()
	s.budget.refill(now, s.rate)
	d.budget.refill(now, min(s.rate, 10))
	if s.budget.tokens < 1 || d.budget.tokens < 1 {
		s.suppressed++
		return false
	}
	return true
}

func (s *managerState) spendFixed(d *destination) bool {
	if !s.checkFixed(d) {
		return false
	}
	s.budget.tokens--
	d.budget.tokens--
	return true
}
