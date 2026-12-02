package desim

import "math"

// Priority controls execution order of events scheduled at the same simulation time.
// Lower values execute first.
type Priority int

const (
	// PriorityUrgent runs before normal events at the same timestamp.
	// Used internally for process initialization, interrupts, and RunUntil stop markers.
	PriorityUrgent Priority = 0

	// PriorityNormal is the default priority for standard events and timeouts.
	PriorityNormal Priority = 1
)

type eventState uint8

const (
	eventPending eventState = iota
	eventTriggered
	eventProcessed
)

type eventCallback struct {
	id uint64
	fn func(Event)
}

// Event is the common interface implemented by all simulation events (BasicEvent,
// ValueEvent[T], Timeout, Process, Condition, resource requests, store operations, etc.).
type Event interface {
	// Env returns the Environment that owns this event.
	Env() *Environment

	// Triggered reports whether the event has been scheduled (or already processed).
	Triggered() bool

	// Processed reports whether the event's callbacks have been executed.
	Processed() bool

	// OK reports whether the event succeeded (false if pending or failed).
	OK() bool

	// Err returns the failure error if the event failed, or nil otherwise.
	Err() error

	// Defuse marks a failed event as handled so it does not abort Environment.Step / Run.
	Defuse()

	base() *baseEvent
}

// baseEvent implements the core SimPy event state machine.
type baseEvent struct {
	env       *Environment
	owner     Event
	kind      string
	state     eventState
	ok        bool
	err       error
	defused   bool
	callbacks []eventCallback
}

func (e *baseEvent) init(env *Environment, owner Event, kind string) {
	e.env = env
	e.owner = owner
	e.kind = kind
}

func (e *baseEvent) Env() *Environment { return e.env }
func (e *baseEvent) Triggered() bool   { return e.state >= eventTriggered }
func (e *baseEvent) Processed() bool   { return e.state == eventProcessed }
func (e *baseEvent) OK() bool          { return e.state >= eventTriggered && e.ok }
func (e *baseEvent) Err() error        { return e.err }
func (e *baseEvent) Defuse()           { e.defused = true }
func (e *baseEvent) base() *baseEvent  { return e }

func (e *baseEvent) addCallback(fn func(Event)) uint64 {
	if e.state == eventProcessed {
		return 0
	}
	id := e.env.nextCallbackID()
	e.callbacks = append(e.callbacks, eventCallback{id: id, fn: fn})
	return id
}

func (e *baseEvent) removeCallback(id uint64) {
	if id == 0 || len(e.callbacks) == 0 {
		return
	}
	for i := range e.callbacks {
		if e.callbacks[i].id == id {
			copy(e.callbacks[i:], e.callbacks[i+1:])
			e.callbacks[len(e.callbacks)-1] = eventCallback{}
			e.callbacks = e.callbacks[:len(e.callbacks)-1]
			return
		}
	}
}

func (e *baseEvent) succeed(priority Priority, delay float64) error {
	if e.state != eventPending {
		return ErrAlreadyTriggered
	}
	e.state = eventTriggered
	e.ok = true
	e.env.schedule(e, priority, delay)
	return nil
}

func (e *baseEvent) fail(err error, priority Priority, delay float64) error {
	if e.state != eventPending {
		return ErrAlreadyTriggered
	}
	if err == nil {
		panic("desim: Event.Fail called with nil error")
	}
	e.state = eventTriggered
	e.ok = false
	e.err = err
	e.env.schedule(e, priority, delay)
	return nil
}

// BasicEvent is a manually triggered event carrying no payload.
type BasicEvent struct {
	baseEvent
}

// Event creates a new pending BasicEvent bound to the environment.
func (env *Environment) Event() *BasicEvent {
	ev := &BasicEvent{}
	ev.init(env, ev, "event")
	return ev
}

// Succeed triggers the event successfully at the current simulation time.
func (ev *BasicEvent) Succeed() error {
	return ev.baseEvent.succeed(PriorityNormal, 0)
}

// Fail triggers the event with err at the current simulation time.
func (ev *BasicEvent) Fail(err error) error {
	return ev.baseEvent.fail(err, PriorityNormal, 0)
}

// ValueEvent is a manually triggered event that carries a strongly-typed value of type T.
type ValueEvent[T any] struct {
	baseEvent
	val T
}

// NewValueEvent creates a new pending ValueEvent[T] bound to env.
func NewValueEvent[T any](env *Environment) *ValueEvent[T] {
	ev := &ValueEvent[T]{}
	ev.init(env, ev, "value_event")
	return ev
}

// Succeed triggers the event with val at the current simulation time.
func (ev *ValueEvent[T]) Succeed(val T) error {
	if ev.state != eventPending {
		return ErrAlreadyTriggered
	}
	ev.val = val
	return ev.baseEvent.succeed(PriorityNormal, 0)
}

// Fail triggers the event with err at the current simulation time.
func (ev *ValueEvent[T]) Fail(err error) error {
	return ev.baseEvent.fail(err, PriorityNormal, 0)
}

// Value returns the value delivered when the event succeeded (zero value otherwise).
func (ev *ValueEvent[T]) Value() T {
	return ev.val
}

// Await blocks process p until ev triggers and returns its typed value or error.
func (ev *ValueEvent[T]) Await(p *Process) (T, error) {
	if err := p.Await(ev); err != nil {
		var zero T
		return zero, err
	}
	return ev.val, nil
}

// Timeout is an event that automatically succeeds after a specified simulation delay.
type Timeout struct {
	baseEvent
	delay float64
}

// Timeout creates and schedules a Timeout event that succeeds after delay simulation time units.
// Panics if delay is negative or NaN. Use Process.Timeout for an error-returning blocking shortcut.
func (env *Environment) Timeout(delay float64) *Timeout {
	if delay < 0 || math.IsNaN(delay) {
		panic("desim: timeout delay must be non-negative")
	}
	t := &Timeout{delay: delay}
	t.init(env, t, "timeout")
	_ = t.baseEvent.succeed(PriorityNormal, delay)
	return t
}

// Delay returns the configured delay for this timeout.
func (t *Timeout) Delay() float64 {
	return t.delay
}

// ConditionFunc evaluates whether a Condition should trigger given the events that have
// succeeded so far and the total number of watched events.
type ConditionFunc func(triggered []Event, total int) bool

// AllEvents triggers a Condition once all watched events have succeeded.
func AllEvents(triggered []Event, total int) bool {
	return len(triggered) == total
}

// AnyEvents triggers a Condition once at least one watched event has succeeded.
func AnyEvents(triggered []Event, _ int) bool {
	return len(triggered) > 0
}

type conditionSub struct {
	ev    Event
	cbID  uint64
}

// Condition is a composite event that triggers when its ConditionFunc evaluates to true
// over a set of watched events (such as AllOf or AnyOf).
type Condition struct {
	baseEvent
	eval      ConditionFunc
	events    []Event
	triggered []Event
	subs      []conditionSub
}

// AllOf returns a Condition that triggers when every event in events has succeeded.
func (env *Environment) AllOf(events ...Event) *Condition {
	return env.Condition(AllEvents, events...)
}

// AnyOf returns a Condition that triggers when any single event in events has succeeded.
func (env *Environment) AnyOf(events ...Event) *Condition {
	return env.Condition(AnyEvents, events...)
}

// Condition returns a composite event governed by eval over events.
func (env *Environment) Condition(eval ConditionFunc, events ...Event) *Condition {
	c := &Condition{
		eval:   eval,
		events: append([]Event(nil), events...),
	}
	c.init(env, c, "condition")

	if len(c.events) == 0 {
		_ = c.baseEvent.succeed(PriorityNormal, 0)
		return c
	}

	// Verify all events belong to the same environment.
	for _, ev := range c.events {
		if ev.Env() != env {
			panic("desim: cannot combine events from different environments")
		}
	}

	// Clean up any remaining subscriptions once the condition itself is processed.
	c.baseEvent.addCallback(func(Event) {
		c.unsubscribeAll()
	})

	for _, ev := range c.events {
		if ev.Processed() {
			c.onChild(ev)
			if c.Triggered() && !c.OK() {
				// Failed immediately; no need to inspect remaining events.
				return c
			}
			continue
		}
		if c.Triggered() && !c.OK() {
			continue
		}
		b := ev.base()
		cbID := b.addCallback(c.onChild)
		c.subs = append(c.subs, conditionSub{ev: ev, cbID: cbID})
	}

	return c
}

func (c *Condition) onChild(ev Event) {
	if c.Processed() {
		return
	}
	if !ev.OK() {
		if !c.Triggered() {
			ev.Defuse()
			_ = c.baseEvent.fail(ev.Err(), PriorityNormal, 0)
			c.unsubscribeAll()
		}
		return
	}
	c.triggered = append(c.triggered, ev)
	if !c.Triggered() && c.eval(c.triggered, len(c.events)) {
		_ = c.baseEvent.succeed(PriorityNormal, 0)
	}
}

func (c *Condition) unsubscribeAll() {
	for _, s := range c.subs {
		s.ev.base().removeCallback(s.cbID)
	}
	c.subs = nil
}

// TriggeredEvents returns the slice of watched events that had succeeded by the time
// this Condition was processed, in the order they completed.
func (c *Condition) TriggeredEvents() []Event {
	out := make([]Event, len(c.triggered))
	copy(out, c.triggered)
	return out
}

// First returns the first watched event that succeeded, or nil if none have succeeded.
func (c *Condition) First() Event {
	if len(c.triggered) == 0 {
		return nil
	}
	return c.triggered[0]
}

// Contains reports whether ev is among the watched events that succeeded.
func (c *Condition) Contains(ev Event) bool {
	for _, t := range c.triggered {
		if t == ev {
			return true
		}
	}
	return false
}
