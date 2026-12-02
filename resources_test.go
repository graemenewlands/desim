package desim

import (
	"errors"
	"math"
	"reflect"
	"testing"
)

func TestResourceFIFOAndReneging(t *testing.T) {
	env := New()
	defer env.Close()

	res := NewResource(env, 1)
	var served []string
	var reneged []string

	// Holder occupies resource from t=0..10.
	env.Go(func(p *Process) error {
		req, err := res.Acquire(p)
		if err != nil {
			return err
		}
		defer req.Release()
		served = append(served, "A")
		return p.Timeout(10)
	})

	// Impatient waiter arrives at t=1, waits at most 3 (reneges at t=4).
	env.Go(func(p *Process) error {
		if err := p.Timeout(1); err != nil {
			return err
		}
		req := res.Request()
		defer req.Release()
		winner, err := p.AwaitAny(req, env.Timeout(3))
		if err != nil {
			return err
		}
		if winner != req {
			reneged = append(reneged, "B")
			return nil
		}
		served = append(served, "B")
		return p.Timeout(5)
	})

	// Patient waiter arrives at t=2, waits until t=10.
	env.Go(func(p *Process) error {
		if err := p.Timeout(2); err != nil {
			return err
		}
		req, err := res.Acquire(p)
		if err != nil {
			return err
		}
		defer req.Release()
		if req.WaitTime() != 8 {
			t.Errorf("expected wait time 8, got %g", req.WaitTime())
		}
		served = append(served, "C")
		return p.Timeout(4)
	})

	if err := env.Run(); err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if !reflect.DeepEqual(served, []string{"A", "C"}) {
		t.Fatalf("unexpected served: %v", served)
	}
	if !reflect.DeepEqual(reneged, []string{"B"}) {
		t.Fatalf("unexpected reneged: %v", reneged)
	}
	if res.Count() != 0 || res.QueueLen() != 0 {
		t.Fatalf("expected clean resource state, got count=%d queue=%d", res.Count(), res.QueueLen())
	}
}

func TestPriorityResource(t *testing.T) {
	env := New()
	defer env.Close()

	res := NewPriorityResource(env, 1)
	var order []string

	// Holder occupies t=0..5.
	env.Go(func(p *Process) error {
		req, err := res.Acquire(p, 0)
		if err != nil {
			return err
		}
		defer req.Release()
		order = append(order, "holder")
		return p.Timeout(5)
	})

	spawn := func(name string, arrive float64, prio int) {
		env.Go(func(p *Process) error {
			if err := p.Timeout(arrive); err != nil {
				return err
			}
			req, err := res.Acquire(p, prio)
			if err != nil {
				return err
			}
			defer req.Release()
			order = append(order, name)
			return p.Timeout(1)
		})
	}

	spawn("low", 1, 10)
	spawn("mid1", 2, 5)
	spawn("mid2", 3, 5)
	spawn("high", 4, 1)

	if err := env.Run(); err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	want := []string{"holder", "high", "mid1", "mid2", "low"}
	if !reflect.DeepEqual(order, want) {
		t.Fatalf("unexpected priority order: got %v, want %v", order, want)
	}
}

func TestPreemptiveResource(t *testing.T) {
	env := New()
	defer env.Close()

	res := NewPreemptiveResource(env, 1)
	var preemptedAt float64
	var preemptUsageSince float64
	var preemptBy *Process
	var highProc *Process
	var log []string

	// Low priority holder (priority 5) starts at t=0 for 10 units.
	env.Go(func(p *Process) error {
		req, err := res.Acquire(p, 5, true)
		if err != nil {
			return err
		}
		defer req.Release()
		log = append(log, "low-start")
		err = p.Timeout(10)
		if err != nil {
			var pe *PreemptedError
			if !errors.Is(err, ErrInterrupted) || !errors.As(err, &pe) {
				t.Errorf("expected *PreemptedError matching ErrInterrupted, got %v", err)
			} else {
				preemptedAt = p.Now()
				preemptUsageSince = pe.UsageSince
				preemptBy = pe.By
			}
			log = append(log, "low-preempted")
			return nil
		}
		log = append(log, "low-done")
		return nil
	})

	// Higher priority non-preemptive request (priority 3, preempt=false) arrives at t=2 -> must NOT evict low (prio 5)!
	env.Go(func(p *Process) error {
		if err := p.Timeout(2); err != nil {
			return err
		}
		req, err := res.Acquire(p, 3, false)
		if err != nil {
			return err
		}
		defer req.Release()
		log = append(log, "nonpreempt-start")
		return p.Timeout(2)
	})

	// Even higher priority preemptive request (priority 2, preempt=true) arrives at t=4 -> evicts low!
	highProc = env.Go(func(p *Process) error {
		if err := p.Timeout(4); err != nil {
			return err
		}
		req, err := res.Acquire(p, 2, true)
		if err != nil {
			return err
		}
		defer req.Release()
		log = append(log, "preemptor-start")
		return p.Timeout(3)
	})

	if err := env.Run(); err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if preemptedAt != 4 || preemptUsageSince != 0 || preemptBy != highProc {
		t.Fatalf("unexpected preemption metadata: at=%g since=%g byMatch=%v",
			preemptedAt, preemptUsageSince, preemptBy == highProc)
	}
	wantLog := []string{"low-start", "low-preempted", "preemptor-start", "nonpreempt-start"}
	if !reflect.DeepEqual(log, wantLog) {
		t.Fatalf("unexpected preemption order: got %v, want %v", log, wantLog)
	}
}

func TestPreemptiveResourceDirectEviction(t *testing.T) {
	env := New()
	defer env.Close()

	res := NewPreemptiveResource(env, 1)
	var log []string
	var peGot *PreemptedError

	// Low priority holder (priority 5) starts at t=0 for 10 units.
	env.Go(func(p *Process) error {
		req, err := res.Acquire(p, 5, true)
		if err != nil {
			return err
		}
		defer req.Release()
		log = append(log, "low-start")
		if err := p.Timeout(10); err != nil {
			if errors.As(err, &peGot) {
				log = append(log, "low-preempted")
				return nil
			}
			return err
		}
		log = append(log, "low-done")
		return nil
	})

	// Equal priority request (priority 5, preempt=true) at t=2 should NOT preempt earlier holder.
	var equalDoneAt float64
	env.Go(func(p *Process) error {
		if err := p.Timeout(2); err != nil {
			return err
		}
		req, err := res.Acquire(p, 5, true)
		if err != nil {
			return err
		}
		defer req.Release()
		log = append(log, "equal-start")
		if err := p.Timeout(1); err != nil {
			return err
		}
		equalDoneAt = p.Now()
		return nil
	})

	// Higher priority request (priority 1, preempt=true) at t=4 DOES preempt low!
	var highProc *Process
	highProc = env.Go(func(p *Process) error {
		if err := p.Timeout(4); err != nil {
			return err
		}
		req, err := res.Acquire(p, 1, true)
		if err != nil {
			return err
		}
		defer req.Release()
		log = append(log, "high-start")
		return p.Timeout(3)
	})

	if err := env.Run(); err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	want := []string{"low-start", "low-preempted", "high-start", "equal-start"}
	if !reflect.DeepEqual(log, want) {
		t.Fatalf("unexpected log: got %v, want %v", log, want)
	}
	if peGot == nil || peGot.By != highProc || peGot.UsageSince != 0 || peGot.Resource != res {
		t.Fatalf("unexpected PreemptedError: %+v", peGot)
	}
	if equalDoneAt != 8 {
		t.Fatalf("expected equal process to finish at t=8, got %g", equalDoneAt)
	}
	// Like SimPy, the interrupted Timeout(10) remains in the queue until drained at t=10.
	if env.Now() != 10 {
		t.Fatalf("expected Now=10 (after draining interrupted timeout), got %g", env.Now())
	}
}

func TestContainerStrictFIFOAndCancel(t *testing.T) {
	env := New()
	defer env.Close()

	tank := NewContainer(env, 100, 10)

	// Invalid amount returns error.
	env.Go(func(p *Process) error {
		if err := tank.Put(p, 0); !errors.Is(err, ErrInvalidAmount) {
			t.Errorf("expected ErrInvalidAmount on Put(0), got %v", err)
		}
		if err := tank.Get(p, -5); !errors.Is(err, ErrInvalidAmount) {
			t.Errorf("expected ErrInvalidAmount on Get(-5), got %v", err)
		}
		return nil
	})

	var order []string

	// Big getter wants 50 at t=0 -> blocks (level=10), cancels at t=5 via timeout!
	env.Go(func(p *Process) error {
		ev := tank.GetEvent(50)
		defer ev.Cancel()
		w, err := p.AwaitAny(ev, env.Timeout(5))
		if err != nil {
			return err
		}
		if w == ev {
			order = append(order, "big-got")
		} else {
			order = append(order, "big-canceled")
		}
		return nil
	})

	// Small getter wants 10 at t=1 -> blocked behind big getter (strict FIFO!) until big cancels at t=5!
	var smallGotAt float64
	env.Go(func(p *Process) error {
		if err := p.Timeout(1); err != nil {
			return err
		}
		if err := tank.Get(p, 10); err != nil {
			return err
		}
		smallGotAt = p.Now()
		order = append(order, "small-got")
		return nil
	})

	if err := env.Run(); err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if smallGotAt != 5 {
		t.Fatalf("expected small getter to unblock when big canceled at t=5, got t=%g", smallGotAt)
	}
	if !reflect.DeepEqual(order, []string{"big-canceled", "small-got"}) {
		t.Fatalf("unexpected container order: %v", order)
	}
	if tank.Level() != 0 {
		t.Fatalf("expected tank level 0, got %g", tank.Level())
	}

	// Unbounded container smoke test.
	env2 := New()
	defer env2.Close()
	infTank := NewContainer(env2, math.Inf(1), 0)
	env2.Go(func(p *Process) error {
		return infTank.Put(p, 1e9)
	})
	if err := env2.Run(); err != nil || infTank.Level() != 1e9 {
		t.Fatalf("unbounded container failed: err=%v level=%g", err, infTank.Level())
	}
}

func TestStorePriorityStoreAndFilterStore(t *testing.T) {
	// 1. Bounded FIFO Store[string]
	env := New()
	defer env.Close()
	st := NewStore[string](env, 2)
	var got []string

	env.Go(func(p *Process) error {
		for _, item := range []string{"a", "b", "c"} {
			if err := st.Put(p, item); err != nil {
				return err
			}
		}
		return nil
	})
	env.Go(func(p *Process) error {
		if err := p.Timeout(3); err != nil {
			return err
		}
		for i := 0; i < 3; i++ {
			item, err := st.Get(p)
			if err != nil {
				return err
			}
			got = append(got, item)
		}
		return nil
	})
	if err := env.Run(); err != nil {
		t.Fatalf("Store run failed: %v", err)
	}
	if !reflect.DeepEqual(got, []string{"a", "b", "c"}) {
		t.Fatalf("unexpected Store items: %v", got)
	}

	// 2. PriorityStore[string]
	env2 := New()
	defer env2.Close()
	ps := NewPriorityStore[string](env2, Unbounded)
	var pGot []string

	env2.Go(func(p *Process) error {
		_ = ps.Put(p, 5, "low")
		_ = ps.Put(p, 1, "high1")
		_ = ps.Put(p, 1, "high2")
		_ = ps.Put(p, 3, "mid")
		return nil
	})
	env2.Go(func(p *Process) error {
		if err := p.Timeout(1); err != nil {
			return err
		}
		for i := 0; i < 4; i++ {
			v, err := ps.Get(p)
			if err != nil {
				return err
			}
			pGot = append(pGot, v)
		}
		return nil
	})
	if err := env2.Run(); err != nil {
		t.Fatalf("PriorityStore run failed: %v", err)
	}
	if !reflect.DeepEqual(pGot, []string{"high1", "high2", "mid", "low"}) {
		t.Fatalf("unexpected PriorityStore order: %v", pGot)
	}

	// 3. FilterStore[machine] — second waiter matches before first waiter (no HOL blocking!)
	type part struct {
		color string
		size  int
	}
	env3 := New()
	defer env3.Close()
	fs := NewFilterStore[part](env3, 2)
	var fOrder []string

	env3.Go(func(p *Process) error {
		item, err := fs.Get(p, func(x part) bool { return x.color == "red" })
		if err != nil {
			return err
		}
		fOrder = append(fOrder, item.color)
		return nil
	})
	env3.Go(func(p *Process) error {
		item, err := fs.Get(p, func(x part) bool { return x.color == "blue" })
		if err != nil {
			return err
		}
		fOrder = append(fOrder, item.color)
		return nil
	})
	env3.Go(func(p *Process) error {
		if err := p.Timeout(1); err != nil {
			return err
		}
		if err := fs.Put(p, part{color: "blue", size: 1}); err != nil {
			return err
		}
		if err := p.Timeout(1); err != nil {
			return err
		}
		return fs.Put(p, part{color: "red", size: 2})
	})

	if err := env3.Run(); err != nil {
		t.Fatalf("FilterStore run failed: %v", err)
	}
	if !reflect.DeepEqual(fOrder, []string{"blue", "red"}) {
		t.Fatalf("unexpected FilterStore order: %v", fOrder)
	}
}
