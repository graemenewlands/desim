package desim

import (
	"fmt"
	"math"
	"runtime"
	"runtime/debug"
)

type resumeMsg struct {
	err  error
	stop bool
}

// Process represents a simulation process backed by a lockstep goroutine.
// A Process is itself an Event that triggers when the process function returns.
type Process struct {
	baseEvent

	fn func(*Process) error

	resumeCh chan resumeMsg
	yieldCh  chan struct{}
	doneCh   chan struct{}

	started    bool
	exited     bool
	target     Event
	targetCBID uint64

	panicVal   any
	panicStack []byte
}

// Go spawns a new simulation process that begins execution on the next simulation step
// (at the current simulation time with PriorityUrgent, matching SimPy).
func (env *Environment) Go(fn func(p *Process) error) *Process {
	if fn == nil {
		panic("desim: nil process function")
	}
	p := &Process{
		fn:       fn,
		resumeCh: make(chan resumeMsg),
		yieldCh:  make(chan struct{}),
		doneCh:   make(chan struct{}),
	}
	p.init(env, p, "process")

	initEv := &baseEvent{}
	initEv.init(env, initEv, "init")
	initEv.addCallback(func(Event) {
		p.stepStart()
	})
	_ = initEv.succeed(PriorityUrgent, 0)

	return p
}

// IsAlive reports whether the process has not yet finished executing.
func (p *Process) IsAlive() bool {
	return !p.Triggered()
}

// Target returns the Event the process is currently awaiting, or nil if not waiting.
func (p *Process) Target() Event {
	return p.target
}

// Now returns the current simulation time of the process's environment.
func (p *Process) Now() float64 {
	return p.env.now
}

// Timeout blocks the process for delay simulation time units.
// Returns ErrNegativeDelay if delay < 0, or *InterruptError if interrupted while waiting.
func (p *Process) Timeout(delay float64) error {
	if delay < 0 || math.IsNaN(delay) {
		return ErrNegativeDelay
	}
	return p.Await(p.env.Timeout(delay))
}

// Await suspends the process until ev is processed or the process is interrupted.
// If ev fails, Await defuses ev and returns its error.
// If the process is interrupted while awaiting ev, Await returns *InterruptError.
func (p *Process) Await(ev Event) error {
	if p.env.closing {
		runtime.Goexit()
	}
	if ev == nil {
		panic("desim: Process.Await called with nil event")
	}
	if ev.Env() != p.env {
		panic("desim: cannot await event from a different environment")
	}

	// If the event was already processed, return immediately without suspending (matches SimPy).
	if ev.Processed() {
		if !ev.OK() {
			ev.Defuse()
			return ev.Err()
		}
		return nil
	}

	p.target = ev
	p.targetCBID = ev.base().addCallback(func(completed Event) {
		// Guard against stale callbacks (e.g., if interrupted right before completion).
		if p.target != completed {
			return
		}
		p.target = nil
		p.targetCBID = 0
		var err error
		if !completed.OK() {
			completed.Defuse()
			err = completed.Err()
		}
		p.stepResume(err)
	})

	// Hand control back to the scheduler and park until resumed.
	p.yieldCh <- struct{}{}
	msg := <-p.resumeCh
	if msg.stop {
		runtime.Goexit()
	}
	return msg.err
}

// AwaitAny suspends the process until any one of events succeeds (or any fails),
// returning the first event that succeeded.
func (p *Process) AwaitAny(events ...Event) (Event, error) {
	cond := p.env.AnyOf(events...)
	if err := p.Await(cond); err != nil {
		return nil, err
	}
	return cond.First(), nil
}

// AwaitAll suspends the process until all events succeed (or any fails).
func (p *Process) AwaitAll(events ...Event) error {
	cond := p.env.AllOf(events...)
	return p.Await(cond)
}

// Interrupt schedules an urgent interruption of this process with the given cause.
// Returns ErrProcessTerminated if the process has already finished, or ErrSelfInterrupt
// if a process tries to interrupt itself.
func (p *Process) Interrupt(cause any) error {
	if p.Triggered() {
		return ErrProcessTerminated
	}
	if p.env.activeProcess == p {
		return ErrSelfInterrupt
	}

	intEv := &baseEvent{}
	intEv.init(p.env, intEv, "interrupt")
	intEv.addCallback(func(Event) {
		if p.Triggered() || p.exited {
			return
		}
		if p.target != nil {
			p.target.base().removeCallback(p.targetCBID)
			p.target = nil
			p.targetCBID = 0
		}
		// If the cause is already an *InterruptError or *PreemptedError, preserve it directly
		// (wrapping PreemptedError in InterruptError? Actually PreemptedError implements
		// Is(ErrInterrupted), or wrapping it inside InterruptError lets both errors.As(&ie)
		// and errors.As(&pe) work cleanly!).
		var err error
		if ie, ok := cause.(*InterruptError); ok {
			err = ie
		} else {
			err = &InterruptError{Cause: cause}
		}
		p.stepResume(err)
	})
	_ = intEv.succeed(PriorityUrgent, 0)
	return nil
}

func (p *Process) stepStart() {
	if p.env.closing || p.env.closed {
		return
	}
	p.started = true
	p.env.liveProcs[p] = struct{}{}

	prev := p.env.activeProcess
	p.env.activeProcess = p
	go p.run()
	<-p.yieldCh
	p.env.activeProcess = prev

	if p.panicVal != nil {
		panic(fmt.Sprintf("desim: panic in process: %v\n%s", p.panicVal, p.panicStack))
	}
}

func (p *Process) stepResume(err error) {
	if p.env.closing || p.env.closed || p.exited {
		return
	}

	prev := p.env.activeProcess
	p.env.activeProcess = p
	p.resumeCh <- resumeMsg{err: err}
	<-p.yieldCh
	p.env.activeProcess = prev

	if p.panicVal != nil {
		panic(fmt.Sprintf("desim: panic in process: %v\n%s", p.panicVal, p.panicStack))
	}
}

func (p *Process) run() {
	var retErr error
	completedNormally := false

	defer func() {
		if r := recover(); r != nil {
			p.panicVal = r
			p.panicStack = debug.Stack()
		}
		p.exited = true
		closing := p.env.closing
		if !closing {
			delete(p.env.liveProcs, p)
			if p.panicVal == nil {
				if completedNormally {
					if retErr != nil {
						_ = p.baseEvent.fail(retErr, PriorityNormal, 0)
					} else {
						_ = p.baseEvent.succeed(PriorityNormal, 0)
					}
				} else {
					// Exited via explicit user runtime.Goexit() while not closing.
					_ = p.baseEvent.succeed(PriorityNormal, 0)
				}
			}
		}
		close(p.doneCh)
		if !closing {
			p.yieldCh <- struct{}{}
		}
	}()

	retErr = p.fn(p)
	completedNormally = true
}

// ResultProcess is a Process that also produces a strongly-typed result of type T
// upon successful completion.
type ResultProcess[T any] struct {
	*Process
	val T
}

// GoResult spawns a new simulation process that returns a typed value of type T.
func GoResult[T any](env *Environment, fn func(p *Process) (T, error)) *ResultProcess[T] {
	if fn == nil {
		panic("desim: nil process function")
	}
	rp := &ResultProcess[T]{}
	rp.Process = env.Go(func(p *Process) error {
		v, err := fn(p)
		if err != nil {
			return err
		}
		rp.val = v
		return nil
	})
	return rp
}

// Value returns the result produced by the process once it completes successfully.
func (rp *ResultProcess[T]) Value() T {
	return rp.val
}

// Await blocks caller until rp finishes and returns its typed result or error.
func (rp *ResultProcess[T]) Await(caller *Process) (T, error) {
	if err := caller.Await(rp.Process); err != nil {
		var zero T
		return zero, err
	}
	return rp.val, nil
}
