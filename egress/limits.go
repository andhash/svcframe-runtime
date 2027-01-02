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
	service      *serviceState
	serviceEpoch uint64        // invalidates old attempts on a rule change or trip
	serviceTrip  chan struct{} // wakes waiters on a trip only
	host         string
	users        int // entire operations, including retry delays and concurrent copies
	idleSince    time.Time
	limit        int
	successes    int
	recovery     recoveryState
	epoch        uint64
	inFlight     int
	waiters      list.List // FIFO of chan struct{}
	budget       bucket
	credit       relativeCredit
}

func (s *managerState) admit(d *destination) {
	for d.inFlight < d.limit && d.waiters.Len() > 0 {
		ready := d.waiters.Remove(d.waiters.Front()).(chan struct{})
		s.admissionStats.Waiting--
		d.inFlight++
		close(ready)
	}
}

// Count FIFO reservations under the same lock as grants. Once granted, a
// waiter owns a host slot even while it waits on the application's slots.
func (s *managerState) acquire(ctx context.Context, d *destination, slots chan struct{}, retry bool) (admission, error) {
	s.mu.Lock()
	if err := ctx.Err(); err != nil {
		s.mu.Unlock()
		return primary, err
	}
	if d.service.blocked(retry) {
		if !retry {
			s.rejectService(d)
		}
		s.mu.Unlock()
		return primary, ErrServiceOpen
	}
	// Decide when to charge the retry under the same settings that
	// govern queue admission, even during a live configuration change.
	kind := primary
	if retry {
		kind = s.prepareRetry(d)
		if kind == deniedRetry {
			s.mu.Unlock()
			return kind, nil
		}
	}
	a := s.admission
	var waiter *list.Element
	if d.inFlight < d.limit {
		d.inFlight++
	} else {
		if a.ShedWhenBusy || (a.MaxQueuedPerHost > 0 && d.waiters.Len() >= a.MaxQueuedPerHost) ||
			(a.MaxQueued > 0 && s.admissionStats.Waiting >= a.MaxQueued) {
			s.admissionStats.Rejected++
			s.mu.Unlock()
			return kind, ErrQueueFull
		}
		waiter = d.waiters.PushBack(make(chan struct{}))
		s.admissionStats.Waiting++
	}
	var stop <-chan struct{}
	if waiter != nil || (slots != nil && !a.ShedWhenBusy) {
		stop = d.tripSignal()
	}
	observers := s.waitObservers
	var started time.Time
	var clock *time.Time
	if stop != nil && len(observers) != 0 {
		clock = &started
		if waiter != nil {
			started = time.Now()
		}
	}
	s.mu.Unlock()
	err := s.waitForSlots(ctx, d, slots, a, waiter, stop, retry, clock)
	if !started.IsZero() {
		s.reportWait(ctx, d, slots, observers, time.Since(started), err)
	}
	return kind, err
}

func (s *managerState) waitForSlots(ctx context.Context, d *destination, slots chan struct{}, a AdmissionConfig, waiter *list.Element, stop <-chan struct{}, retry bool, clock *time.Time) error {
	wait := ctx
	if a.MaxQueueWaitMS > 0 && (waiter != nil || slots != nil) {
		var cancel context.CancelFunc
		wait, cancel = context.WithTimeout(ctx, time.Duration(a.MaxQueueWaitMS)*time.Millisecond)
		defer cancel()
	}
	if waiter != nil {
		ready := waiter.Value.(chan struct{})
		var interrupted bool
		select {
		case <-ready:
		case <-wait.Done():
			interrupted = true
		case <-stop:
			interrupted = true
		}
		if interrupted {
			s.mu.Lock()
			defer s.mu.Unlock()
			select {
			case <-ready:
				// Cancellation raced with a grant. Pass the slot on.
				d.inFlight--
				s.admit(d)
			default:
				d.waiters.Remove(waiter)
				s.admissionStats.Waiting--
			}
			return s.waitError(ctx, d, stop, retry)
		}
	}
	if err := takeSlot(wait, slots, a.ShedWhenBusy, stop, clock); err != nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		d.inFlight--
		s.admit(d)
		if err == ErrQueueFull {
			s.admissionStats.Rejected++
			return err
		}
		return s.waitError(ctx, d, stop, retry)
	}
	return nil
}

// An operation deadline or explicit cancellation is not local shedding.
func (s *managerState) waitError(ctx context.Context, d *destination, stop <-chan struct{}, retry bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-stop:
		if !retry {
			s.rejectService(d)
		}
		return ErrServiceOpen
	default:
	}
	s.admissionStats.TimedOut++
	return ErrQueueTimeout
}

func takeSlot(ctx context.Context, slots chan struct{}, immediate bool, stop <-chan struct{}, clock *time.Time) error {
	if slots == nil || ctx.Err() != nil {
		return ctx.Err()
	}
	if immediate {
		select {
		case slots <- struct{}{}:
			return nil
		default:
			return ErrQueueFull
		}
	}
	// Only start a separate clock if there was no preceding FIFO wait.
	if clock != nil && clock.IsZero() {
		select {
		case slots <- struct{}{}:
			return nil
		case <-stop:
			return ErrServiceOpen
		case <-ctx.Done():
			return ctx.Err()
		default:
			*clock = time.Now()
		}
	}
	select {
	case slots <- struct{}{}:
		return nil
	case <-stop:
		return ErrServiceOpen
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *managerState) release(d *destination) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d.inFlight--
	s.admit(d)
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
	s.setAdmission(c.Admission)
	if c.ServiceBreaker != s.serviceBreaker {
		s.serviceBreaker = c.ServiceBreaker
		for _, d := range s.hosts {
			d.serviceEpoch++
			d.service = newService(d.host, c.ServiceBreaker.Enabled)
		}
	}
	changed := c.Parallel != s.parallel || c.AIMD != s.aimd || c.AIMDRecovery != s.recovery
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
			d.recovery = recoveryState{}
			s.admit(d)
		}
	}
	s.rate = c.RetryPerMinute
	s.parallel = c.Parallel
	s.aimd = c.AIMD
	s.recovery = c.AIMDRecovery
}

// The caller holds mu.
func (s *managerState) target(host string) *destination {
	if d := s.hosts[host]; d != nil {
		return d
	}
	// User-defined provider URLs must not create an unbounded metrics map.
	if len(s.hosts) >= 512 {
		return nil
	}
	d := &destination{host: host, limit: s.parallel, service: newService(host, s.serviceBreaker.Enabled)}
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
