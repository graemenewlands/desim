// Package queue provides deterministic min-heap queues used internally by desim.
package queue

import (
	"container/heap"
	"math"
)

// EventEntry is an item scheduled in an EventQueue.
type EventEntry[T any] struct {
	Time     float64
	Priority int
	ID       uint64
	Item     T
}

type eventHeap[T any] []EventEntry[T]

func (h eventHeap[T]) Len() int { return len(h) }

func (h eventHeap[T]) Less(i, j int) bool {
	if h[i].Time != h[j].Time {
		return h[i].Time < h[j].Time
	}
	if h[i].Priority != h[j].Priority {
		return h[i].Priority < h[j].Priority
	}
	return h[i].ID < h[j].ID
}

func (h eventHeap[T]) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *eventHeap[T]) Push(x any) {
	*h = append(*h, x.(EventEntry[T]))
}

func (h *eventHeap[T]) Pop() any {
	old := *h
	n := len(old)
	entry := old[n-1]
	var zero EventEntry[T]
	old[n-1] = zero // avoid retaining pointer
	*h = old[:n-1]
	return entry
}

// EventQueue is a deterministic min-heap ordered by (Time, Priority, ID).
type EventQueue[T any] struct {
	h eventHeap[T]
}

// Len returns the number of queued entries.
func (q *EventQueue[T]) Len() int { return len(q.h) }

// PeekTime returns the timestamp of the next entry, or +Inf if empty.
func (q *EventQueue[T]) PeekTime() float64 {
	if len(q.h) == 0 {
		return math.Inf(1)
	}
	return q.h[0].Time
}

// Push inserts an entry into the queue.
func (q *EventQueue[T]) Push(t float64, priority int, id uint64, item T) {
	heap.Push(&q.h, EventEntry[T]{
		Time:     t,
		Priority: priority,
		ID:       id,
		Item:     item,
	})
}

// Pop removes and returns the earliest entry in (Time, Priority, ID) order.
func (q *EventQueue[T]) Pop() EventEntry[T] {
	return heap.Pop(&q.h).(EventEntry[T])
}

// Reset discards all entries in the queue.
func (q *EventQueue[T]) Reset() {
	q.h = nil
}

// PriorityEntry is an item stored in a PriorityQueue.
type PriorityEntry[T any] struct {
	Priority int
	ID       uint64
	Item     T
}

type priorityHeap[T any] []PriorityEntry[T]

func (h priorityHeap[T]) Len() int { return len(h) }

func (h priorityHeap[T]) Less(i, j int) bool {
	if h[i].Priority != h[j].Priority {
		return h[i].Priority < h[j].Priority
	}
	return h[i].ID < h[j].ID
}

func (h priorityHeap[T]) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *priorityHeap[T]) Push(x any) {
	*h = append(*h, x.(PriorityEntry[T]))
}

func (h *priorityHeap[T]) Pop() any {
	old := *h
	n := len(old)
	entry := old[n-1]
	var zero PriorityEntry[T]
	old[n-1] = zero
	*h = old[:n-1]
	return entry
}

// PriorityQueue is a deterministic min-heap ordered by (Priority, ID).
type PriorityQueue[T any] struct {
	h priorityHeap[T]
}

// Len returns the number of queued entries.
func (q *PriorityQueue[T]) Len() int { return len(q.h) }

// Push inserts an entry into the priority queue.
func (q *PriorityQueue[T]) Push(priority int, id uint64, item T) {
	heap.Push(&q.h, PriorityEntry[T]{
		Priority: priority,
		ID:       id,
		Item:     item,
	})
}

// Pop removes and returns the lowest-priority-value (highest priority) entry.
func (q *PriorityQueue[T]) Pop() PriorityEntry[T] {
	return heap.Pop(&q.h).(PriorityEntry[T])
}
