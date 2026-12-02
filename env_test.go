package desim

import (
	"errors"
	"math"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestEnvironmentBasicTimeoutsAndOrder(t *testing.T) {
	env := New(WithInitialTime(10))
	defer env.Close()

	if env.Now() != 10 {
		t.Fatalf("expected initial time 10, got %g", env.Now())
	}
	if !math.IsInf(env.Peek(), 1) {
		t.Fatalf("expected +Inf peek on empty queue, got %g", env.Peek())
	}

	var log []string
	env.Go(func(p *Process) error {
		log = append(log, "A@10")
		if err := p.Timeout(5); err != nil {
			return err
		}
		log = append(log, "A@15")
		if err := p.Timeout(5); err != nil {
			return err
		}
		log = append(log, "A@20")
		return nil
	})
	env.Go(func(p *Process) error {
		log = append(log, "B@10")
		if err := p.Timeout(5); err != nil {
			return err
		}
		log = append(log, "B@15")
		return nil
	})

	if err := env.Run(); err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if env.Now() != 20 {
		t.Fatalf("expected final time 20, got %g", env.Now())
	}

	want := []string{"A@10", "B@10", "A@15", "B@15", "A@20"}
	if !reflect.DeepEqual(log, want) {
		t.Fatalf("unexpected execution order: got %v, want %v", log, want)
	}
}

func TestRunUntilPauseAndResume(t *testing.T) {
	env := New()
	defer env.Close()

	var ticks []float64
	env.Go(func(p *Process) error {
		for {
			if err := p.Timeout(5); err != nil {
				return err
			}
			ticks = append(ticks, p.Now())
		}
	})

	// RunUntil(10) executes t < 10 (i.e. t=5), advances Now() to 10, leaves t=10 queued.
	if err := env.RunUntil(10); err != nil {
		t.Fatalf("RunUntil(10) failed: %v", err)
	}
	if env.Now() != 10 {
		t.Fatalf("expected Now=10, got %g", env.Now())
	}
	if !reflect.DeepEqual(ticks, []float64{5}) {
		t.Fatalf("expected ticks [5], got %v", ticks)
	}

	// RunUntil(10) at Now=10 is a clean no-op.
	if err := env.RunUntil(10); err != nil {
		t.Fatalf("RunUntil(10) no-op failed: %v", err)
	}
	if err := env.RunUntil(9); !errors.Is(err, ErrInvalidUntil) {
		t.Fatalf("expected ErrInvalidUntil, got %v", err)
	}

	// Resuming to 21 should execute t=10, t=15, t=20.
	if err := env.RunUntil(21); err != nil {
		t.Fatalf("RunUntil(21) failed: %v", err)
	}
	if env.Now() != 21 {
		t.Fatalf("expected Now=21, got %g", env.Now())
	}
	want := []float64{5, 10, 15, 20}
	if !reflect.DeepEqual(ticks, want) {
		t.Fatalf("expected ticks %v, got %v", want, ticks)
	}
}

func TestRunUntilEvent(t *testing.T) {
	env := New()
	defer env.Close()

	ev := env.Event()
	env.Go(func(p *Process) error {
		if err := p.Timeout(7); err != nil {
			return err
		}
		return ev.Succeed()
	})
	env.Go(func(p *Process) error {
		return p.Timeout(100)
	})

	if err := env.RunUntilEvent(ev); err != nil {
		t.Fatalf("RunUntilEvent failed: %v", err)
	}
	if env.Now() != 7 {
		t.Fatalf("expected Now=7, got %g", env.Now())
	}

	// Never-triggered event returns ErrEventNotTriggered.
	env2 := New()
	defer env2.Close()
	never := env2.Event()
	env2.Go(func(p *Process) error { return p.Timeout(3) })
	if err := env2.RunUntilEvent(never); !errors.Is(err, ErrEventNotTriggered) {
		t.Fatalf("expected ErrEventNotTriggered, got %v", err)
	}
}

func TestValueEventAndResultProcess(t *testing.T) {
	env := New()
	defer env.Close()

	ve := NewValueEvent[string](env)
	worker := GoResult(env, func(p *Process) (int, error) {
		if err := p.Timeout(4); err != nil {
			return 0, err
		}
		_ = ve.Succeed("hello")
		if err := p.Timeout(3); err != nil {
			return 0, err
		}
		return 42, nil
	})

	var gotStr string
	var gotNum int
	env.Go(func(p *Process) error {
		s, err := ve.Await(p)
		if err != nil {
			return err
		}
		gotStr = s
		n, err := worker.Await(p)
		if err != nil {
			return err
		}
		gotNum = n
		return nil
	})

	if err := env.Run(); err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if gotStr != "hello" || gotNum != 42 || env.Now() != 7 {
		t.Fatalf("unexpected results: str=%q num=%d now=%g", gotStr, gotNum, env.Now())
	}
	if err := ve.Succeed("again"); !errors.Is(err, ErrAlreadyTriggered) {
		t.Fatalf("expected ErrAlreadyTriggered, got %v", err)
	}
}

func TestProcessErrorPropagationAndHandling(t *testing.T) {
	boom := errors.New("boom")

	// Unhandled process error aborts env.Run().
	env1 := New()
	defer env1.Close()
	env1.Go(func(p *Process) error {
		if err := p.Timeout(3); err != nil {
			return err
		}
		return boom
	})
	if err := env1.Run(); !errors.Is(err, boom) {
		t.Fatalf("expected unhandled error boom, got %v", err)
	}

	// Handled process error (awaited by another process) does NOT abort env.Run().
	env2 := New()
	defer env2.Close()
	child := env2.Go(func(p *Process) error {
		if err := p.Timeout(3); err != nil {
			return err
		}
		return boom
	})
	var caught error
	env2.Go(func(p *Process) error {
		caught = p.Await(child)
		return nil
	})
	if err := env2.Run(); err != nil {
		t.Fatalf("expected Run to succeed when error is handled, got %v", err)
	}
	if !errors.Is(caught, boom) {
		t.Fatalf("expected parent to catch boom, got %v", caught)
	}
}

func TestProcessInterrupts(t *testing.T) {
	env := New()
	defer env.Close()

	causeErr := errors.New("charge needed")
	var interruptTimes []float64
	var gotCauses []any
	var selfErr error

	target := env.Go(func(p *Process) error {
		selfErr = p.Interrupt("self")
		for len(interruptTimes) < 2 {
			err := p.Timeout(10)
			if errors.Is(err, ErrInterrupted) {
				var ie *InterruptError
				if !errors.As(err, &ie) {
					t.Errorf("expected *InterruptError via errors.As")
				}
				interruptTimes = append(interruptTimes, p.Now())
				gotCauses = append(gotCauses, ie.Cause)
				if len(interruptTimes) == 1 && !errors.Is(err, causeErr) {
					t.Errorf("expected wrapped causeErr via errors.Is")
				}
				continue
			}
			return err
		}
		return nil
	})

	env.Go(func(p *Process) error {
		if err := p.Timeout(3); err != nil {
			return err
		}
		if err := target.Interrupt(causeErr); err != nil {
			return err
		}
		if err := p.Timeout(4); err != nil {
			return err
		}
		if err := target.Interrupt("second"); err != nil {
			return err
		}
		if err := p.Timeout(5); err != nil {
			return err
		}
		// Target has finished by now.
		if err := target.Interrupt("too late"); !errors.Is(err, ErrProcessTerminated) {
			t.Errorf("expected ErrProcessTerminated, got %v", err)
		}
		return nil
	})

	if err := env.Run(); err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if !errors.Is(selfErr, ErrSelfInterrupt) {
		t.Fatalf("expected ErrSelfInterrupt, got %v", selfErr)
	}
	if !reflect.DeepEqual(interruptTimes, []float64{3, 7}) {
		t.Fatalf("unexpected interrupt times: %v", interruptTimes)
	}
	if len(gotCauses) != 2 || gotCauses[1] != "second" {
		t.Fatalf("unexpected interrupt causes: %v", gotCauses)
	}
}

func TestConditionsAllOfAnyOfCustom(t *testing.T) {
	env := New()
	defer env.Close()

	var anyWinner Event
	var anyTime, allTime, customTime float64

	env.Go(func(p *Process) error {
		t1 := env.Timeout(5)
		t2 := env.Timeout(10)
		w, err := p.AwaitAny(t1, t2)
		if err != nil {
			return err
		}
		anyWinner = w
		anyTime = p.Now()
		if w != t1 {
			t.Errorf("expected t1 to win AnyOf")
		}

		// t1 is already processed; AllOf(t1, t2) should wait for t2 at t=10.
		if err := p.AwaitAll(t1, t2); err != nil {
			return err
		}
		allTime = p.Now()

		// Custom condition: wait for 2 of 3 timeouts.
		a := env.Timeout(2)
		b := env.Timeout(4)
		c := env.Timeout(8)
		cond := env.Condition(func(triggered []Event, _ int) bool {
			return len(triggered) >= 2
		}, a, b, c)
		if err := p.Await(cond); err != nil {
			return err
		}
		customTime = p.Now()
		if !cond.Contains(a) || !cond.Contains(b) || cond.Contains(c) {
			t.Errorf("unexpected custom condition triggered set: %v", cond.TriggeredEvents())
		}
		return nil
	})

	if err := env.Run(); err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if anyWinner == nil || anyTime != 5 || allTime != 10 || customTime != 14 {
		t.Fatalf("unexpected condition timings: any=%g all=%g custom=%g", anyTime, allTime, customTime)
	}
}

func TestConditionChildFailure(t *testing.T) {
	env := New()
	defer env.Close()

	boom := errors.New("child failed")
	ev := env.Event()
	env.Go(func(p *Process) error {
		if err := p.Timeout(2); err != nil {
			return err
		}
		return ev.Fail(boom)
	})

	var gotErr error
	env.Go(func(p *Process) error {
		_, gotErr = p.AwaitAny(ev, env.Timeout(10))
		return nil
	})

	if err := env.Run(); err != nil {
		t.Fatalf("expected Run to succeed because Condition error was caught, got %v", err)
	}
	if !errors.Is(gotErr, boom) {
		t.Fatalf("expected boom from AwaitAny, got %v", gotErr)
	}
}

func TestNoGoroutineLeaksOnClose(t *testing.T) {
	runtime.GC()
	time.Sleep(10 * time.Millisecond)
	before := runtime.NumGoroutine()

	deferRuns := 0
	const sims = 200
	for i := 0; i < sims; i++ {
		env := New()
		res := NewResource(env, 1)

		// Process that ignores errors in an infinite loop AND holds a deferred Release.
		env.Go(func(p *Process) error {
			defer func() { deferRuns++ }()
			req := res.Request()
			defer req.Release()
			_ = p.Await(req)
			for {
				_ = p.Timeout(1)
			}
		})

		// Second infinite generator.
		env.Go(func(p *Process) error {
			defer func() { deferRuns++ }()
			for {
				_ = p.Timeout(2)
			}
		})

		if err := env.RunUntil(5); err != nil {
			t.Fatalf("sim %d failed: %v", i, err)
		}
		env.Close()
		// Close should be idempotent.
		env.Close()
		if err := env.Step(); !errors.Is(err, ErrClosed) {
			t.Fatalf("expected ErrClosed after Close, got %v", err)
		}
	}

	if deferRuns != sims*2 {
		t.Fatalf("expected %d defer executions during teardown, got %d", sims*2, deferRuns)
	}

	// Give runtime a moment to finish exiting goroutines.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		if runtime.NumGoroutine() <= before+2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	after := runtime.NumGoroutine()
	if after > before+2 {
		t.Fatalf("goroutine leak detected: before=%d after=%d", before, after)
	}
}

func TestProcessPanicPropagation(t *testing.T) {
	env := New()
	defer env.Close()

	env.Go(func(p *Process) error {
		if err := p.Timeout(1); err != nil {
			return err
		}
		panic("unexpected bug")
	})

	defer func() {
		r := recover()
		if r == nil {
			t.Fatalf("expected panic to propagate out of env.Run()")
		}
		if !strings.Contains(r.(string), "unexpected bug") {
			t.Fatalf("unexpected panic value: %v", r)
		}
	}()

	_ = env.Run()
}
