package raft

import (
	"sync"
	"time"
)

// Timer is a resettable, stoppable timer created by a Clock.
type Timer interface {
	C() <-chan time.Time
	Reset(d time.Duration) bool
	Stop() bool
}

// Clock abstracts wall-clock time and timers so Raft election and heartbeat
// logic can run against real time or a deterministic fake clock in tests.
type Clock interface {
	Now() time.Time
	After(d time.Duration) <-chan time.Time
	NewTimer(d time.Duration) Timer
}

// RealClock delegates directly to Go's standard time package.
type RealClock struct{}

// NewRealClock returns a Clock backed by system time.
func NewRealClock() RealClock {
	return RealClock{}
}

func (RealClock) Now() time.Time                         { return time.Now() }
func (RealClock) After(d time.Duration) <-chan time.Time { return time.After(d) }
func (RealClock) NewTimer(d time.Duration) Timer         { return &realTimer{t: time.NewTimer(d)} }

type realTimer struct {
	t *time.Timer
}

func (r *realTimer) C() <-chan time.Time        { return r.t.C }
func (r *realTimer) Reset(d time.Duration) bool { return r.t.Reset(d) }
func (r *realTimer) Stop() bool                 { return r.t.Stop() }

// FakeClock is a thread-safe, manually advanced Clock for deterministic tests.
type FakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
}

// NewFakeClock creates a FakeClock starting at the given timestamp.
func NewFakeClock(start time.Time) *FakeClock {
	return &FakeClock{now: start}
}

func (f *FakeClock) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

func (f *FakeClock) After(d time.Duration) <-chan time.Time {
	return f.NewTimer(d).C()
}

func (f *FakeClock) NewTimer(d time.Duration) Timer {
	f.mu.Lock()
	defer f.mu.Unlock()

	ft := &fakeTimer{
		clock:    f,
		ch:       make(chan time.Time, 1),
		deadline: f.now.Add(d),
		active:   true,
	}
	if d <= 0 {
		ft.active = false
		ft.ch <- f.now
		return ft
	}
	f.timers = append(f.timers, ft)
	return ft
}

// Advance moves the fake clock forward by d and fires all active timers
// whose deadline is <= the new time.
func (f *FakeClock) Advance(d time.Duration) {
	if d < 0 {
		panic("raft: FakeClock.Advance called with negative duration")
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	f.now = f.now.Add(d)
	remaining := f.timers[:0]
	for _, ft := range f.timers {
		if !ft.active {
			continue
		}
		if !ft.deadline.After(f.now) {
			ft.active = false
			select {
			case ft.ch <- f.now:
			default:
			}
		} else {
			remaining = append(remaining, ft)
		}
	}
	f.timers = remaining
}

type fakeTimer struct {
	clock    *FakeClock
	ch       chan time.Time
	deadline time.Time
	active   bool
}

func (ft *fakeTimer) C() <-chan time.Time {
	return ft.ch
}

func (ft *fakeTimer) Stop() bool {
	ft.clock.mu.Lock()
	defer ft.clock.mu.Unlock()

	wasActive := ft.active
	ft.active = false
	return wasActive
}

func (ft *fakeTimer) Reset(d time.Duration) bool {
	ft.clock.mu.Lock()
	defer ft.clock.mu.Unlock()

	wasActive := ft.active
	// Drain any unread tick so Reset behaves cleanly.
	select {
	case <-ft.ch:
	default:
	}

	if d <= 0 {
		ft.active = false
		ft.ch <- ft.clock.now
		return wasActive
	}

	ft.deadline = ft.clock.now.Add(d)
	if !ft.active {
		ft.active = true
		ft.clock.timers = append(ft.clock.timers, ft)
	}
	return wasActive
}
