package desim

import (
	"math"

	"github.com/graemenewlands/desim/internal/queue"
)

// Unbounded may be passed as capacity to NewStore, NewPriorityStore, or NewFilterStore
// to create a store with effectively unlimited capacity.
const Unbounded = math.MaxInt

// StoreAction describes a state transition on a Store, PriorityStore, or FilterStore.
type StoreAction uint8

const (
	StorePutDone StoreAction = iota
	StoreGetDone
)

// StoreEvent is emitted to opt-in store observers when items are added or removed.
type StoreEvent struct {
	Time        float64
	Action      StoreAction
	Len         int
	Capacity    int
	PutQueueLen int
	GetQueueLen int
}

// StorePut is an Event representing a pending or completed Put on a Store, PriorityStore, or FilterStore.
type StorePut[T any] struct {
	baseEvent
	item     T
	priority int
	canceled bool
	cancelFn func(*StorePut[T])
}

// Item returns the item being put into the store.
func (e *StorePut[T]) Item() T { return e.item }

// Priority returns the priority of the item (used by PriorityStore).
func (e *StorePut[T]) Priority() int { return e.priority }

// Cancel removes the pending put from the queue if it has not yet succeeded.
func (e *StorePut[T]) Cancel() {
	if e == nil || e.canceled || e.Triggered() || e.env.closing || e.env.closed {
		return
	}
	e.canceled = true
	if e.cancelFn != nil {
		e.cancelFn(e)
	}
}

// StoreGet is an Event representing a pending or completed Get on a Store, PriorityStore, or FilterStore.
type StoreGet[T any] struct {
	baseEvent
	val      T
	priority int
	filter   func(T) bool
	canceled bool
	cancelFn func(*StoreGet[T])
}

// Value returns the item retrieved from the store once the event succeeds.
func (e *StoreGet[T]) Value() T { return e.val }

// Priority returns the priority of the retrieved item (populated by PriorityStore).
func (e *StoreGet[T]) Priority() int { return e.priority }

// Cancel removes the pending get from the queue if it has not yet succeeded.
func (e *StoreGet[T]) Cancel() {
	if e == nil || e.canceled || e.Triggered() || e.env.closing || e.env.closed {
		return
	}
	e.canceled = true
	if e.cancelFn != nil {
		e.cancelFn(e)
	}
}

// Store models a FIFO queue of typed objects with a configurable capacity.
type Store[T any] struct {
	env       *Environment
	capacity  int
	items     []T
	putQueue  []*StorePut[T]
	getQueue  []*StoreGet[T]
	observers []func(StoreEvent)
}

// NewStore creates a typed FIFO Store with the given positive capacity (use Unbounded for unlimited).
func NewStore[T any](env *Environment, capacity int) *Store[T] {
	if env == nil {
		panic("desim: nil environment")
	}
	if capacity <= 0 {
		panic("desim: store capacity must be positive (use desim.Unbounded for unlimited)")
	}
	return &Store[T]{
		env:      env,
		capacity: capacity,
	}
}

func (s *Store[T]) Env() *Environment { return s.env }
func (s *Store[T]) Capacity() int     { return s.capacity }
func (s *Store[T]) Len() int          { return len(s.items) }
func (s *Store[T]) PutQueueLen() int  { return len(s.putQueue) }
func (s *Store[T]) GetQueueLen() int  { return len(s.getQueue) }

// Items returns a shallow copy of the items currently stored in FIFO order.
func (s *Store[T]) Items() []T {
	out := make([]T, len(s.items))
	copy(out, s.items)
	return out
}

// AddObserver registers an opt-in callback invoked whenever items are put or retrieved.
func (s *Store[T]) AddObserver(fn func(StoreEvent)) {
	if fn != nil {
		s.observers = append(s.observers, fn)
	}
}

func (s *Store[T]) emit(action StoreAction) {
	if len(s.observers) == 0 {
		return
	}
	ev := StoreEvent{
		Time:        s.env.now,
		Action:      action,
		Len:         len(s.items),
		Capacity:    s.capacity,
		PutQueueLen: len(s.putQueue),
		GetQueueLen: len(s.getQueue),
	}
	for _, obs := range s.observers {
		obs(ev)
	}
}

// PutEvent creates a Put event for storing item. Pair with `defer ev.Cancel()` when using AwaitAny.
func (s *Store[T]) PutEvent(item T) *StorePut[T] {
	ev := &StorePut[T]{
		item:     item,
		cancelFn: s.cancelPut,
	}
	ev.init(s.env, ev, "store_put")
	s.putQueue = append(s.putQueue, ev)
	s.triggerPut()
	return ev
}

// Put blocks process p until item is placed into the store (or p is interrupted).
func (s *Store[T]) Put(p *Process, item T) error {
	ev := s.PutEvent(item)
	if err := p.Await(ev); err != nil {
		ev.Cancel()
		return err
	}
	return nil
}

// GetEvent creates a Get event for retrieving the next FIFO item.
// Pair with `defer ev.Cancel()` when using AwaitAny.
func (s *Store[T]) GetEvent() *StoreGet[T] {
	ev := &StoreGet[T]{
		cancelFn: s.cancelGet,
	}
	ev.init(s.env, ev, "store_get")
	s.getQueue = append(s.getQueue, ev)
	s.triggerGet()
	return ev
}

// Get blocks process p until an item is retrieved from the store (or p is interrupted).
func (s *Store[T]) Get(p *Process) (T, error) {
	ev := s.GetEvent()
	if err := p.Await(ev); err != nil {
		ev.Cancel()
		var zero T
		return zero, err
	}
	return ev.val, nil
}

func (s *Store[T]) triggerPut() {
	progressed := false
	for len(s.putQueue) > 0 && len(s.items) < s.capacity {
		ev := s.putQueue[0]
		copy(s.putQueue, s.putQueue[1:])
		s.putQueue[len(s.putQueue)-1] = nil
		s.putQueue = s.putQueue[:len(s.putQueue)-1]

		s.items = append(s.items, ev.item)
		_ = ev.baseEvent.succeed(PriorityNormal, 0)
		s.emit(StorePutDone)
		progressed = true
	}
	if progressed && len(s.getQueue) > 0 {
		s.triggerGet()
	}
}

func (s *Store[T]) triggerGet() {
	progressed := false
	for len(s.getQueue) > 0 && len(s.items) > 0 {
		ev := s.getQueue[0]
		copy(s.getQueue, s.getQueue[1:])
		s.getQueue[len(s.getQueue)-1] = nil
		s.getQueue = s.getQueue[:len(s.getQueue)-1]

		var zero T
		item := s.items[0]
		copy(s.items, s.items[1:])
		s.items[len(s.items)-1] = zero
		s.items = s.items[:len(s.items)-1]

		ev.val = item
		_ = ev.baseEvent.succeed(PriorityNormal, 0)
		s.emit(StoreGetDone)
		progressed = true
	}
	if progressed && len(s.putQueue) > 0 {
		s.triggerPut()
	}
}

func (s *Store[T]) cancelPut(target *StorePut[T]) {
	for i, ev := range s.putQueue {
		if ev == target {
			copy(s.putQueue[i:], s.putQueue[i+1:])
			s.putQueue[len(s.putQueue)-1] = nil
			s.putQueue = s.putQueue[:len(s.putQueue)-1]
			s.triggerPut()
			return
		}
	}
}

func (s *Store[T]) cancelGet(target *StoreGet[T]) {
	for i, ev := range s.getQueue {
		if ev == target {
			copy(s.getQueue[i:], s.getQueue[i+1:])
			s.getQueue[len(s.getQueue)-1] = nil
			s.getQueue = s.getQueue[:len(s.getQueue)-1]
			s.triggerGet()
			return
		}
	}
}

// --- PriorityStore[T] ---

// PriorityStore stores typed items retrieved in priority order
// (lower priority numbers are popped first, FIFO among equal priorities).
type PriorityStore[T any] struct {
	env       *Environment
	capacity  int
	items     queue.PriorityQueue[T]
	nextSeq   uint64
	putQueue  []*StorePut[T]
	getQueue  []*StoreGet[T]
	observers []func(StoreEvent)
}

// NewPriorityStore creates a PriorityStore[T] with the given positive capacity (use Unbounded for unlimited).
func NewPriorityStore[T any](env *Environment, capacity int) *PriorityStore[T] {
	if env == nil {
		panic("desim: nil environment")
	}
	if capacity <= 0 {
		panic("desim: store capacity must be positive (use desim.Unbounded for unlimited)")
	}
	return &PriorityStore[T]{
		env:      env,
		capacity: capacity,
	}
}

func (s *PriorityStore[T]) Env() *Environment { return s.env }
func (s *PriorityStore[T]) Capacity() int     { return s.capacity }
func (s *PriorityStore[T]) Len() int          { return s.items.Len() }
func (s *PriorityStore[T]) PutQueueLen() int  { return len(s.putQueue) }
func (s *PriorityStore[T]) GetQueueLen() int  { return len(s.getQueue) }

func (s *PriorityStore[T]) AddObserver(fn func(StoreEvent)) {
	if fn != nil {
		s.observers = append(s.observers, fn)
	}
}

func (s *PriorityStore[T]) emit(action StoreAction) {
	if len(s.observers) == 0 {
		return
	}
	ev := StoreEvent{
		Time:        s.env.now,
		Action:      action,
		Len:         s.items.Len(),
		Capacity:    s.capacity,
		PutQueueLen: len(s.putQueue),
		GetQueueLen: len(s.getQueue),
	}
	for _, obs := range s.observers {
		obs(ev)
	}
}

// PutEvent creates a Put event storing item with the given priority (lower = retrieved first).
func (s *PriorityStore[T]) PutEvent(priority int, item T) *StorePut[T] {
	ev := &StorePut[T]{
		item:     item,
		priority: priority,
		cancelFn: s.cancelPut,
	}
	ev.init(s.env, ev, "priority_store_put")
	s.putQueue = append(s.putQueue, ev)
	s.triggerPut()
	return ev
}

// Put blocks process p until item is placed into the PriorityStore at the given priority.
func (s *PriorityStore[T]) Put(p *Process, priority int, item T) error {
	ev := s.PutEvent(priority, item)
	if err := p.Await(ev); err != nil {
		ev.Cancel()
		return err
	}
	return nil
}

// GetEvent creates a Get event for retrieving the highest-priority (lowest numeric priority) item.
func (s *PriorityStore[T]) GetEvent() *StoreGet[T] {
	ev := &StoreGet[T]{
		cancelFn: s.cancelGet,
	}
	ev.init(s.env, ev, "priority_store_get")
	s.getQueue = append(s.getQueue, ev)
	s.triggerGet()
	return ev
}

// Get blocks process p until the highest-priority item is retrieved.
func (s *PriorityStore[T]) Get(p *Process) (T, error) {
	ev := s.GetEvent()
	if err := p.Await(ev); err != nil {
		ev.Cancel()
		var zero T
		return zero, err
	}
	return ev.val, nil
}

func (s *PriorityStore[T]) triggerPut() {
	progressed := false
	for len(s.putQueue) > 0 && s.items.Len() < s.capacity {
		ev := s.putQueue[0]
		copy(s.putQueue, s.putQueue[1:])
		s.putQueue[len(s.putQueue)-1] = nil
		s.putQueue = s.putQueue[:len(s.putQueue)-1]

		s.nextSeq++
		s.items.Push(ev.priority, s.nextSeq, ev.item)
		_ = ev.baseEvent.succeed(PriorityNormal, 0)
		s.emit(StorePutDone)
		progressed = true
	}
	if progressed && len(s.getQueue) > 0 {
		s.triggerGet()
	}
}

func (s *PriorityStore[T]) triggerGet() {
	progressed := false
	for len(s.getQueue) > 0 && s.items.Len() > 0 {
		ev := s.getQueue[0]
		copy(s.getQueue, s.getQueue[1:])
		s.getQueue[len(s.getQueue)-1] = nil
		s.getQueue = s.getQueue[:len(s.getQueue)-1]

		entry := s.items.Pop()
		ev.val = entry.Item
		ev.priority = entry.Priority
		_ = ev.baseEvent.succeed(PriorityNormal, 0)
		s.emit(StoreGetDone)
		progressed = true
	}
	if progressed && len(s.putQueue) > 0 {
		s.triggerPut()
	}
}

func (s *PriorityStore[T]) cancelPut(target *StorePut[T]) {
	for i, ev := range s.putQueue {
		if ev == target {
			copy(s.putQueue[i:], s.putQueue[i+1:])
			s.putQueue[len(s.putQueue)-1] = nil
			s.putQueue = s.putQueue[:len(s.putQueue)-1]
			s.triggerPut()
			return
		}
	}
}

func (s *PriorityStore[T]) cancelGet(target *StoreGet[T]) {
	for i, ev := range s.getQueue {
		if ev == target {
			copy(s.getQueue[i:], s.getQueue[i+1:])
			s.getQueue[len(s.getQueue)-1] = nil
			s.getQueue = s.getQueue[:len(s.getQueue)-1]
			s.triggerGet()
			return
		}
	}
}

// --- FilterStore[T] ---

// FilterStore models a store where Get requests specify a predicate filter(item) bool.
// Matching SimPy semantics, FilterStore scans all waiting Get requests whenever items
// become available, so non-matching head waiters do not block matching requests behind them.
type FilterStore[T any] struct {
	env       *Environment
	capacity  int
	items     []T
	putQueue  []*StorePut[T]
	getQueue  []*StoreGet[T]
	observers []func(StoreEvent)
}

// NewFilterStore creates a FilterStore[T] with the given positive capacity (use Unbounded for unlimited).
func NewFilterStore[T any](env *Environment, capacity int) *FilterStore[T] {
	if env == nil {
		panic("desim: nil environment")
	}
	if capacity <= 0 {
		panic("desim: store capacity must be positive (use desim.Unbounded for unlimited)")
	}
	return &FilterStore[T]{
		env:      env,
		capacity: capacity,
	}
}

func (s *FilterStore[T]) Env() *Environment { return s.env }
func (s *FilterStore[T]) Capacity() int     { return s.capacity }
func (s *FilterStore[T]) Len() int          { return len(s.items) }
func (s *FilterStore[T]) PutQueueLen() int  { return len(s.putQueue) }
func (s *FilterStore[T]) GetQueueLen() int  { return len(s.getQueue) }

// Items returns a shallow copy of items currently in the FilterStore.
func (s *FilterStore[T]) Items() []T {
	out := make([]T, len(s.items))
	copy(out, s.items)
	return out
}

func (s *FilterStore[T]) AddObserver(fn func(StoreEvent)) {
	if fn != nil {
		s.observers = append(s.observers, fn)
	}
}

func (s *FilterStore[T]) emit(action StoreAction) {
	if len(s.observers) == 0 {
		return
	}
	ev := StoreEvent{
		Time:        s.env.now,
		Action:      action,
		Len:         len(s.items),
		Capacity:    s.capacity,
		PutQueueLen: len(s.putQueue),
		GetQueueLen: len(s.getQueue),
	}
	for _, obs := range s.observers {
		obs(ev)
	}
}

// PutEvent creates a Put event for storing item.
func (s *FilterStore[T]) PutEvent(item T) *StorePut[T] {
	ev := &StorePut[T]{
		item:     item,
		cancelFn: s.cancelPut,
	}
	ev.init(s.env, ev, "filter_store_put")
	s.putQueue = append(s.putQueue, ev)
	s.triggerPut()
	return ev
}

// Put blocks process p until item is placed into the FilterStore.
func (s *FilterStore[T]) Put(p *Process, item T) error {
	ev := s.PutEvent(item)
	if err := p.Await(ev); err != nil {
		ev.Cancel()
		return err
	}
	return nil
}

// GetEvent creates a Get event that matches the first item satisfying filter.
// If filter is nil, any item matches.
func (s *FilterStore[T]) GetEvent(filter func(T) bool) *StoreGet[T] {
	ev := &StoreGet[T]{
		filter:   filter,
		cancelFn: s.cancelGet,
	}
	ev.init(s.env, ev, "filter_store_get")
	s.getQueue = append(s.getQueue, ev)
	s.triggerGet()
	return ev
}

// Get blocks process p until an item satisfying filter is retrieved (nil filter matches any item).
func (s *FilterStore[T]) Get(p *Process, filter func(T) bool) (T, error) {
	ev := s.GetEvent(filter)
	if err := p.Await(ev); err != nil {
		ev.Cancel()
		var zero T
		return zero, err
	}
	return ev.val, nil
}

func (s *FilterStore[T]) triggerPut() {
	progressed := false
	for len(s.putQueue) > 0 && len(s.items) < s.capacity {
		ev := s.putQueue[0]
		copy(s.putQueue, s.putQueue[1:])
		s.putQueue[len(s.putQueue)-1] = nil
		s.putQueue = s.putQueue[:len(s.putQueue)-1]

		s.items = append(s.items, ev.item)
		_ = ev.baseEvent.succeed(PriorityNormal, 0)
		s.emit(StorePutDone)
		progressed = true
	}
	if progressed && len(s.getQueue) > 0 {
		s.triggerGet()
	}
}

func (s *FilterStore[T]) triggerGet() {
	progressed := false
	i := 0
	for i < len(s.getQueue) && len(s.items) > 0 {
		ev := s.getQueue[i]
		matchIdx := -1
		for j, item := range s.items {
			if ev.filter == nil || ev.filter(item) {
				matchIdx = j
				break
			}
		}
		if matchIdx == -1 {
			i++
			continue
		}

		// Remove waiter ev from getQueue.
		copy(s.getQueue[i:], s.getQueue[i+1:])
		s.getQueue[len(s.getQueue)-1] = nil
		s.getQueue = s.getQueue[:len(s.getQueue)-1]

		// Remove matched item from items.
		var zero T
		item := s.items[matchIdx]
		copy(s.items[matchIdx:], s.items[matchIdx+1:])
		s.items[len(s.items)-1] = zero
		s.items = s.items[:len(s.items)-1]

		ev.val = item
		_ = ev.baseEvent.succeed(PriorityNormal, 0)
		s.emit(StoreGetDone)
		progressed = true
	}
	if progressed && len(s.putQueue) > 0 {
		s.triggerPut()
	}
}

func (s *FilterStore[T]) cancelPut(target *StorePut[T]) {
	for i, ev := range s.putQueue {
		if ev == target {
			copy(s.putQueue[i:], s.putQueue[i+1:])
			s.putQueue[len(s.putQueue)-1] = nil
			s.putQueue = s.putQueue[:len(s.putQueue)-1]
			s.triggerPut()
			return
		}
	}
}

func (s *FilterStore[T]) cancelGet(target *StoreGet[T]) {
	for i, ev := range s.getQueue {
		if ev == target {
			copy(s.getQueue[i:], s.getQueue[i+1:])
			s.getQueue[len(s.getQueue)-1] = nil
			s.getQueue = s.getQueue[:len(s.getQueue)-1]
			s.triggerGet()
			return
		}
	}
}
