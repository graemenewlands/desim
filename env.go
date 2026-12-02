package desim

import (
	"math"

	"github.com/graemenewlands/desim/internal/queue"
)

// EventTrace describes a processed simulation event for opt-in monitoring hooks.
type EventTrace struct {
	Time     float64
	Priority Priority
	EventID  uint64
	Kind     string
	Event    Event
	OK       bool
	Err      error
}

// EnvOption configures a new Environment.
type EnvOption func(*Environment)

// WithInitialTime sets the starting simulation clock (default 0).
func WithInitialTime(t float64) EnvOption {
	return func(env *Environment) {
		env.now = t
	}
}

// WithEventObserver registers an opt-in callback invoked whenever an event is processed.
// When no observer is registered, event processing incurs zero monitoring overhead.
func WithEventObserver(fn func(EventTrace)) EnvOption {
	return func(env *Environment) {
		if fn != nil {
			env.observers = append(env.observers, fn)
		}
	}
}

// Environment is the discrete-event simulation execution context.
// An Environment is single-threaded and deterministic; all simulation processes
// run in lockstep with the event loop. Call defer env.Close() to ensure parked
// process goroutines are cleanly unwound when the simulation finishes.
type Environment struct {
	now           float64
	queue         queue.EventQueue[*baseEvent]
	nextEventID   uint64
	nextCBID      uint64
	activeProcess *Process

	// liveProcs tracks started process goroutines that have not yet exited,
	// so Close() can unwind them cleanly with zero leaks.
	liveProcs map[*Process]struct{}
	closing   bool
	closed    bool

	observers []func(EventTrace)
}

// New creates a new discrete-event Environment.
func New(opts ...EnvOption) *Environment {
	env := &Environment{
		liveProcs: make(map[*Process]struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(env)
		}
	}
	return env
}

// Now returns the current simulation time.
func (env *Environment) Now() float64 {
	return env.now
}

// ActiveProcess returns the currently executing Process, or nil if called outside a process.
func (env *Environment) ActiveProcess() *Process {
	return env.activeProcess
}

// Peek returns the timestamp of the next scheduled event, or +Inf if the queue is empty.
func (env *Environment) Peek() float64 {
	return env.queue.PeekTime()
}

// AddEventObserver attaches an opt-in observer invoked whenever an event is processed.
func (env *Environment) AddEventObserver(fn func(EventTrace)) {
	if fn != nil {
		env.observers = append(env.observers, fn)
	}
}

func (env *Environment) nextCallbackID() uint64 {
	env.nextCBID++
	return env.nextCBID
}

func (env *Environment) schedule(ev *baseEvent, priority Priority, delay float64) {
	if env.closing || env.closed {
		return
	}
	env.nextEventID++
	env.queue.Push(env.now+delay, int(priority), env.nextEventID, ev)
}

// Step processes the next scheduled event in chronological order.
// Returns ErrEmptySchedule if no events remain, ErrClosed if the environment was closed,
// or the unhandled error of a failed event.
func (env *Environment) Step() error {
	if env.closed {
		return ErrClosed
	}
	if env.queue.Len() == 0 {
		return ErrEmptySchedule
	}

	se := env.queue.Pop()
	env.now = se.Time
	ev := se.Item

	// Take ownership of callbacks before marking processed, matching SimPy semantics.
	cbs := ev.callbacks
	ev.callbacks = nil
	ev.state = eventProcessed

	for _, cb := range cbs {
		cb.fn(ev.owner)
	}

	if len(env.observers) > 0 {
		trace := EventTrace{
			Time:     se.Time,
			Priority: Priority(se.Priority),
			EventID:  se.ID,
			Kind:     ev.kind,
			Event:    ev.owner,
			OK:       ev.ok,
			Err:      ev.err,
		}
		for _, obs := range env.observers {
			obs(trace)
		}
	}

	if !ev.ok && !ev.defused {
		return ev.err
	}
	return nil
}

// Run executes scheduled events until the event queue becomes empty or an unhandled
// event/process error occurs.
func (env *Environment) Run() error {
	if env.closed {
		return ErrClosed
	}
	for {
		err := env.Step()
		if err == ErrEmptySchedule {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// RunUntil advances the simulation up to time until.
// Matching SimPy semantics, all events with timestamp < until (and urgent events at until
// scheduled earlier) are processed, and env.Now() advances to until before returning.
// Normal events scheduled exactly at until remain queued for a subsequent Run/RunUntil call.
func (env *Environment) RunUntil(until float64) error {
	if env.closed {
		return ErrClosed
	}
	if math.IsNaN(until) || until < env.now {
		return ErrInvalidUntil
	}
	if until == env.now {
		return nil
	}

	stopped := false
	stopEv := &baseEvent{}
	stopEv.init(env, stopEv, "stop")
	stopEv.addCallback(func(Event) {
		stopped = true
	})
	_ = stopEv.succeed(PriorityUrgent, until-env.now)

	for !stopped {
		err := env.Step()
		if err != nil {
			return err
		}
	}
	return nil
}

// RunUntilEvent runs the simulation until target is processed.
// If the event queue empties before target triggers, returns ErrEventNotTriggered.
func (env *Environment) RunUntilEvent(target Event) error {
	if env.closed {
		return ErrClosed
	}
	if target == nil {
		return env.Run()
	}
	if target.Env() != env {
		panic("desim: RunUntilEvent target belongs to a different environment")
	}
	if target.Processed() {
		if !target.OK() && !target.base().defused {
			return target.Err()
		}
		return nil
	}

	done := false
	target.base().addCallback(func(Event) {
		done = true
	})

	for !done {
		err := env.Step()
		if err == ErrEmptySchedule {
			return ErrEventNotTriggered
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// Close cleanly tears down any remaining parked process goroutines via runtime.Goexit,
// running their deferred cleanup functions one at a time with zero goroutine leaks.
// Close is idempotent and should typically be called via defer env.Close().
func (env *Environment) Close() {
	if env.closed {
		return
	}
	env.closing = true

	// Drain liveProcs sequentially so only one goroutine executes at a time
	// (preserving single-threaded, race-free execution even during defer cleanup).
	for len(env.liveProcs) > 0 {
		for p := range env.liveProcs {
			delete(env.liveProcs, p)
			if !p.exited {
				p.resumeCh <- resumeMsg{stop: true}
				<-p.doneCh
			}
			break
		}
	}

	env.queue.Reset()
	env.closing = false
	env.closed = true
}
