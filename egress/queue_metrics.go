// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"slices"
	"sync/atomic"
	"time"
)

type waitObserver struct {
	observe func(context.Context, time.Duration, error)
	stopped atomic.Bool
}

// ObserveQueueWait registers a synchronous observer for attempts that wait
// for a destination or [Options.Slots]. One observation covers both waits,
// excluding backoff and callback execution. Immediate admissions and
// rejections are omitted. The error is nil on admission, [ErrQueueTimeout],
// [ErrServiceOpen], or the operation context error.
//
// The observer runs outside the manager lock and may run concurrently.
// It must return promptly and must not panic. The returned function stops
// future observations, including for queued attempts. It is safe to call
// repeatedly and does not wait for callbacks already in progress.
func (m *Manager) ObserveQueueWait(fn func(context.Context, time.Duration, error)) func() {
	if fn == nil {
		return func() {}
	}
	o := &waitObserver{observe: fn}
	s := &m.state
	s.mu.Lock()
	// Waiters retain an immutable slice until admission completes.
	s.waitObservers = append(slices.Clip(s.waitObservers), o)
	s.mu.Unlock()
	return func() {
		if o.stopped.Swap(true) {
			return
		}
		s.mu.Lock()
		i := slices.Index(s.waitObservers, o)
		s.waitObservers = slices.Delete(slices.Clone(s.waitObservers), i, i+1)
		s.mu.Unlock()
	}
}

// If an observer panics, pass on any grants before the panic escapes.
func (s *managerState) reportWait(ctx context.Context, d *destination, slots chan struct{}, observers []*waitObserver, elapsed time.Duration, err error) {
	granted := err == nil
	defer func() {
		if granted {
			s.releaseSlots(d, slots)
		}
	}()
	for _, o := range observers {
		if !o.stopped.Load() {
			o.observe(ctx, elapsed, err)
		}
	}
	granted = false
}
