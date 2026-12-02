package desim

import (
	"errors"
	"math"
	"testing"
	"time"
)

func almostEqual(a, b, tol float64) bool {
	return math.Abs(a-b) <= tol
}

func TestRealtimeEnvironmentMockClock(t *testing.T) {
	fakeNow := time.Unix(1_700_000_000, 0)
	var sleeps []time.Duration

	rt := NewRealtime([]RealtimeOption{WithFactor(0.5), WithStrict(true)})
	defer rt.Close()
	rt.nowFn = func() time.Time { return fakeNow }
	rt.sleepFn = func(d time.Duration) {
		sleeps = append(sleeps, d)
		fakeNow = fakeNow.Add(d)
	}
	rt.Sync()

	rt.Go(func(p *Process) error {
		if err := p.Timeout(2); err != nil {
			return err
		}
		return p.Timeout(4)
	})

	if err := rt.Run(); err != nil {
		t.Fatalf("Realtime Run failed: %v", err)
	}
	if rt.Now() != 6 {
		t.Fatalf("expected Now=6, got %g", rt.Now())
	}
	// Sim t=2 -> 1.0s sleep; Sim t=6 -> 2.0s more sleep.
	if len(sleeps) != 2 || sleeps[0] != time.Second || sleeps[1] != 2*time.Second {
		t.Fatalf("unexpected sleeps: %v", sleeps)
	}
}

func TestRealtimeEnvironmentStrictBehindSchedule(t *testing.T) {
	fakeNow := time.Unix(1_700_000_000, 0)
	rt := NewRealtime([]RealtimeOption{WithFactor(0.1), WithStrict(true)})
	defer rt.Close()
	rt.nowFn = func() time.Time { return fakeNow }
	rt.sleepFn = func(d time.Duration) { fakeNow = fakeNow.Add(d) }
	rt.Sync()

	rt.Go(func(p *Process) error {
		// Simulate expensive CPU work inside process causing wall clock to jump 0.5s (> factor 0.1s).
		fakeNow = fakeNow.Add(500 * time.Millisecond)
		return p.Timeout(1)
	})

	err := rt.Run()
	if !errors.Is(err, ErrBehindSchedule) {
		t.Fatalf("expected ErrBehindSchedule in strict mode, got %v", err)
	}

	// Non-strict mode should continue smoothly.
	fakeNow = time.Unix(1_700_000_000, 0)
	rt2 := NewRealtime([]RealtimeOption{WithFactor(0.1), WithStrict(false)})
	defer rt2.Close()
	rt2.nowFn = func() time.Time { return fakeNow }
	rt2.sleepFn = func(d time.Duration) { fakeNow = fakeNow.Add(d) }
	rt2.Sync()

	rt2.Go(func(p *Process) error {
		fakeNow = fakeNow.Add(500 * time.Millisecond)
		return p.Timeout(1)
	})
	if err := rt2.Run(); err != nil {
		t.Fatalf("expected non-strict RealtimeEnvironment to succeed, got %v", err)
	}
}

func TestRealtimeEnvironmentWallClockSmoke(t *testing.T) {
	rt := NewRealtime([]RealtimeOption{WithFactor(0.01), WithStrict(false)})
	defer rt.Close()

	rt.Go(func(p *Process) error {
		return p.Timeout(3) // ~30ms
	})

	start := time.Now()
	if err := rt.Run(); err != nil {
		t.Fatalf("wall-clock smoke test failed: %v", err)
	}
	elapsed := time.Since(start)
	if elapsed < 20*time.Millisecond {
		t.Fatalf("expected at least ~20ms wall-clock elapsed, got %v", elapsed)
	}
}

func TestMonitoringCollectorsAndEventObserver(t *testing.T) {
	var tracedKinds []string
	env := New(WithEventObserver(func(tr EventTrace) {
		tracedKinds = append(tracedKinds, tr.Kind)
	}))
	defer env.Close()

	res := NewResource(env, 1)
	rStats := TrackResource(res)

	tank := NewContainer(env, 100, 50)
	cStats := TrackContainer(tank)

	st := NewStore[int](env, 10)
	sStats := TrackStore(st)

	// Holder 1: t=0..5 (no wait, no queue).
	// Holder 2: arrives t=1, waits t=1..5 (wait=4, queue=1 for 4s), holds t=5..10.
	// Total run horizon: t=0..20.
	// Busy time = 10 out of 20 => utilization = 0.5, avgCount = 0.5.
	// Queue time = 1 * 4 = 4 out of 20 => avgQueueLen = 0.2, maxQueueLen = 1.
	// AvgWait = (0 + 4) / 2 = 2.0, MaxWait = 4.0.
	env.Go(func(p *Process) error {
		req, err := res.Acquire(p)
		if err != nil {
			return err
		}
		defer req.Release()
		return p.Timeout(5)
	})
	env.Go(func(p *Process) error {
		if err := p.Timeout(1); err != nil {
			return err
		}
		req, err := res.Acquire(p)
		if err != nil {
			return err
		}
		defer req.Release()
		return p.Timeout(5)
	})

	// Container: starts at 50 (t=0..10), Put(50) at t=10 -> 100 (t=10..20). AvgLevel = 75.
	env.Go(func(p *Process) error {
		if err := p.Timeout(10); err != nil {
			return err
		}
		return tank.Put(p, 50)
	})

	// Store: Put 2 items at t=0 (len=2 for t=0..10), Get 2 items at t=10 (len=0 for t=10..20). AvgLen = 1.
	env.Go(func(p *Process) error {
		_ = st.Put(p, 1)
		_ = st.Put(p, 2)
		if err := p.Timeout(10); err != nil {
			return err
		}
		_, _ = st.Get(p)
		_, _ = st.Get(p)
		return nil
	})

	if err := env.RunUntil(20); err != nil {
		t.Fatalf("RunUntil(20) failed: %v", err)
	}

	if !almostEqual(rStats.Utilization(), 0.5, 1e-9) {
		t.Fatalf("expected utilization 0.5, got %g", rStats.Utilization())
	}
	if !almostEqual(rStats.AvgQueueLen(), 0.2, 1e-9) || rStats.MaxQueueLen() != 1 {
		t.Fatalf("unexpected queue stats: avg=%g max=%d", rStats.AvgQueueLen(), rStats.MaxQueueLen())
	}
	if !almostEqual(rStats.AvgWait(), 2.0, 1e-9) || !almostEqual(rStats.MaxWait(), 4.0, 1e-9) {
		t.Fatalf("unexpected wait stats: avg=%g max=%g", rStats.AvgWait(), rStats.MaxWait())
	}
	if rStats.Granted() != 2 || rStats.Canceled() != 0 || rStats.MaxCount() != 1 {
		t.Fatalf("unexpected counts: granted=%d canceled=%d maxCount=%d",
			rStats.Granted(), rStats.Canceled(), rStats.MaxCount())
	}

	if !almostEqual(cStats.AvgLevel(), 75, 1e-9) || cStats.MinLevel() != 50 || cStats.MaxLevel() != 100 {
		t.Fatalf("unexpected container stats: avg=%g min=%g max=%g",
			cStats.AvgLevel(), cStats.MinLevel(), cStats.MaxLevel())
	}
	if cStats.Puts() != 1 || cStats.TotalPut() != 50 {
		t.Fatalf("unexpected container put stats: puts=%d total=%g", cStats.Puts(), cStats.TotalPut())
	}

	if !almostEqual(sStats.AvgLen(), 1.0, 1e-9) || sStats.MaxLen() != 2 || sStats.Puts() != 2 || sStats.Gets() != 2 {
		t.Fatalf("unexpected store stats: avg=%g max=%d puts=%d gets=%d",
			sStats.AvgLen(), sStats.MaxLen(), sStats.Puts(), sStats.Gets())
	}

	if len(tracedKinds) == 0 {
		t.Fatalf("expected event observer to capture traced events")
	}
}
