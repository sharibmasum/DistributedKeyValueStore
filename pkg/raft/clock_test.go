package raft

import (
	"testing"
	"time"
)

func TestFakeClockAdvanceAndTimers(t *testing.T) {
	start := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	clk := NewFakeClock(start)

	if got := clk.Now(); !got.Equal(start) {
		t.Fatalf("Now() = %v, want %v", got, start)
	}

	t1 := clk.NewTimer(100 * time.Millisecond)
	t2 := clk.NewTimer(250 * time.Millisecond)

	clk.Advance(99 * time.Millisecond)
	select {
	case <-t1.C():
		t.Fatal("t1 fired early")
	default:
	}

	clk.Advance(1 * time.Millisecond)
	select {
	case ts := <-t1.C():
		if !ts.Equal(start.Add(100 * time.Millisecond)) {
			t.Fatalf("t1 fired at %v, want %v", ts, start.Add(100*time.Millisecond))
		}
	default:
		t.Fatal("t1 did not fire at deadline")
	}

	// Stop t2 before its deadline and verify it never fires.
	if !t2.Stop() {
		t.Fatal("expected t2.Stop() to return true")
	}
	clk.Advance(200 * time.Millisecond)
	select {
	case <-t2.C():
		t.Fatal("stopped timer t2 fired")
	default:
	}

	// Reset t2 and verify it fires at the new deadline.
	t2.Reset(50 * time.Millisecond)
	clk.Advance(50 * time.Millisecond)
	select {
	case ts := <-t2.C():
		want := start.Add(350 * time.Millisecond)
		if !ts.Equal(want) {
			t.Fatalf("reset t2 fired at %v, want %v", ts, want)
		}
	default:
		t.Fatal("reset timer t2 did not fire")
	}
}

func TestFakeClockZeroDurationFiresImmediately(t *testing.T) {
	clk := NewFakeClock(time.Unix(0, 0))
	select {
	case <-clk.After(0):
	default:
		t.Fatal("After(0) did not fire immediately")
	}
}

func TestRealClockSmoke(t *testing.T) {
	clk := NewRealClock()
	before := clk.Now()
	tm := clk.NewTimer(5 * time.Millisecond)
	defer tm.Stop()
	<-tm.C()
	if clk.Now().Before(before) {
		t.Fatal("real clock moved backwards")
	}
}
