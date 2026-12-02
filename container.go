package desim

import "math"

// ContainerAction describes a state transition on a Container.
type ContainerAction uint8

const (
	ContainerPutDone ContainerAction = iota
	ContainerGetDone
)

// ContainerEvent is emitted to opt-in Container observers when the container level changes.
type ContainerEvent struct {
	Time        float64
	Action      ContainerAction
	Amount      float64
	Level       float64
	Capacity    float64
	PutQueueLen int
	GetQueueLen int
}

// ContainerPut is an Event representing a pending or completed Put on a Container.
type ContainerPut struct {
	baseEvent
	amount   float64
	canceled bool
	cancelFn func(*ContainerPut)
}

// Amount returns the amount being put into the container.
func (e *ContainerPut) Amount() float64 { return e.amount }

// Cancel removes the pending put from the container queue if it has not yet succeeded.
// Safe to call multiple times or after the event has already succeeded.
func (e *ContainerPut) Cancel() {
	if e == nil || e.canceled || e.Triggered() || e.env.closing || e.env.closed {
		return
	}
	e.canceled = true
	if e.cancelFn != nil {
		e.cancelFn(e)
	}
}

// ContainerGet is an Event representing a pending or completed Get on a Container.
type ContainerGet struct {
	baseEvent
	amount   float64
	canceled bool
	cancelFn func(*ContainerGet)
}

// Amount returns the amount requested from the container.
func (e *ContainerGet) Amount() float64 { return e.amount }

// Cancel removes the pending get from the container queue if it has not yet succeeded.
// Safe to call multiple times or after the event has already succeeded.
func (e *ContainerGet) Cancel() {
	if e == nil || e.canceled || e.Triggered() || e.env.closing || e.env.closed {
		return
	}
	e.canceled = true
	if e.cancelFn != nil {
		e.cancelFn(e)
	}
}

// Container models a homogeneous amount of continuous or discrete matter (e.g., fuel,
// water, memory) with a bounded (or +Inf) capacity and strict FIFO put/get queues.
type Container struct {
	env       *Environment
	capacity  float64
	level     float64
	putQueue  []*ContainerPut
	getQueue  []*ContainerGet
	observers []func(ContainerEvent)
}

// NewContainer creates a Container with capacity (> 0, may be math.Inf(1)) and initial level (0 <= init <= capacity).
func NewContainer(env *Environment, capacity, init float64) *Container {
	if env == nil {
		panic("desim: nil environment")
	}
	if capacity <= 0 || math.IsNaN(capacity) {
		panic("desim: container capacity must be positive")
	}
	if init < 0 || math.IsNaN(init) || init > capacity {
		panic("desim: container initial level must be within [0, capacity]")
	}
	return &Container{
		env:      env,
		capacity: capacity,
		level:    init,
	}
}

func (c *Container) Env() *Environment { return c.env }
func (c *Container) Capacity() float64 { return c.capacity }
func (c *Container) Level() float64    { return c.level }
func (c *Container) PutQueueLen() int  { return len(c.putQueue) }
func (c *Container) GetQueueLen() int  { return len(c.getQueue) }

// AddObserver registers an opt-in callback invoked whenever Container level changes.
func (c *Container) AddObserver(fn func(ContainerEvent)) {
	if fn != nil {
		c.observers = append(c.observers, fn)
	}
}

func (c *Container) emit(action ContainerAction, amount float64) {
	if len(c.observers) == 0 {
		return
	}
	ev := ContainerEvent{
		Time:        c.env.now,
		Action:      action,
		Amount:      amount,
		Level:       c.level,
		Capacity:    c.capacity,
		PutQueueLen: len(c.putQueue),
		GetQueueLen: len(c.getQueue),
	}
	for _, obs := range c.observers {
		obs(ev)
	}
}

// PutEvent creates a Put event for adding amount to the container.
// Panics if amount <= 0 or NaN. Pair with `defer ev.Cancel()` when using AwaitAny.
func (c *Container) PutEvent(amount float64) *ContainerPut {
	if amount <= 0 || math.IsNaN(amount) {
		panic("desim: container put amount must be positive")
	}
	ev := &ContainerPut{
		amount:   amount,
		cancelFn: c.cancelPut,
	}
	ev.init(c.env, ev, "container_put")
	c.putQueue = append(c.putQueue, ev)
	c.triggerPut()
	return ev
}

// Put blocks process p until amount has been added to the container (or p is interrupted).
// Returns ErrInvalidAmount if amount <= 0 or NaN.
func (c *Container) Put(p *Process, amount float64) error {
	if amount <= 0 || math.IsNaN(amount) {
		return ErrInvalidAmount
	}
	ev := c.PutEvent(amount)
	if err := p.Await(ev); err != nil {
		ev.Cancel()
		return err
	}
	return nil
}

// GetEvent creates a Get event for removing amount from the container.
// Panics if amount <= 0 or NaN. Pair with `defer ev.Cancel()` when using AwaitAny.
func (c *Container) GetEvent(amount float64) *ContainerGet {
	if amount <= 0 || math.IsNaN(amount) {
		panic("desim: container get amount must be positive")
	}
	ev := &ContainerGet{
		amount:   amount,
		cancelFn: c.cancelGet,
	}
	ev.init(c.env, ev, "container_get")
	c.getQueue = append(c.getQueue, ev)
	c.triggerGet()
	return ev
}

// Get blocks process p until amount has been removed from the container (or p is interrupted).
// Returns ErrInvalidAmount if amount <= 0 or NaN.
func (c *Container) Get(p *Process, amount float64) error {
	if amount <= 0 || math.IsNaN(amount) {
		return ErrInvalidAmount
	}
	ev := c.GetEvent(amount)
	if err := p.Await(ev); err != nil {
		ev.Cancel()
		return err
	}
	return nil
}

func (c *Container) triggerPut() {
	progressed := false
	for len(c.putQueue) > 0 {
		ev := c.putQueue[0]
		if c.capacity-c.level < ev.amount {
			break // Strict FIFO: head-of-line blocks later puts (matches SimPy)
		}
		copy(c.putQueue, c.putQueue[1:])
		c.putQueue[len(c.putQueue)-1] = nil
		c.putQueue = c.putQueue[:len(c.putQueue)-1]

		c.level += ev.amount
		_ = ev.baseEvent.succeed(PriorityNormal, 0)
		c.emit(ContainerPutDone, ev.amount)
		progressed = true
	}
	if progressed && len(c.getQueue) > 0 {
		c.triggerGet()
	}
}

func (c *Container) triggerGet() {
	progressed := false
	for len(c.getQueue) > 0 {
		ev := c.getQueue[0]
		if c.level < ev.amount {
			break // Strict FIFO: head-of-line blocks later gets (matches SimPy)
		}
		copy(c.getQueue, c.getQueue[1:])
		c.getQueue[len(c.getQueue)-1] = nil
		c.getQueue = c.getQueue[:len(c.getQueue)-1]

		c.level -= ev.amount
		_ = ev.baseEvent.succeed(PriorityNormal, 0)
		c.emit(ContainerGetDone, ev.amount)
		progressed = true
	}
	if progressed && len(c.putQueue) > 0 {
		c.triggerPut()
	}
}

func (c *Container) cancelPut(target *ContainerPut) {
	for i, ev := range c.putQueue {
		if ev == target {
			copy(c.putQueue[i:], c.putQueue[i+1:])
			c.putQueue[len(c.putQueue)-1] = nil
			c.putQueue = c.putQueue[:len(c.putQueue)-1]
			c.triggerPut()
			return
		}
	}
}

func (c *Container) cancelGet(target *ContainerGet) {
	for i, ev := range c.getQueue {
		if ev == target {
			copy(c.getQueue[i:], c.getQueue[i+1:])
			c.getQueue[len(c.getQueue)-1] = nil
			c.getQueue = c.getQueue[:len(c.getQueue)-1]
			c.triggerGet()
			return
		}
	}
}
