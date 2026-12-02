package queue

import (
	"math"
	"testing"
)

func TestEventQueueOrdering(t *testing.T) {
	var q EventQueue[string]
	if !math.IsInf(q.PeekTime(), 1) {
		t.Fatalf("expected +Inf PeekTime on empty queue, got %g", q.PeekTime())
	}

	q.Push(10, 1, 1, "t10-normal-1")
	q.Push(5, 1, 2, "t5-normal")
	q.Push(5, 0, 3, "t5-urgent")
	q.Push(10, 1, 0, "t10-normal-0")

	if q.PeekTime() != 5 {
		t.Fatalf("expected PeekTime 5, got %g", q.PeekTime())
	}

	want := []string{"t5-urgent", "t5-normal", "t10-normal-0", "t10-normal-1"}
	for _, w := range want {
		got := q.Pop().Item
		if got != w {
			t.Fatalf("expected %q, got %q", w, got)
		}
	}
	if q.Len() != 0 {
		t.Fatalf("expected empty queue, got len=%d", q.Len())
	}
}

func TestPriorityQueueOrdering(t *testing.T) {
	var q PriorityQueue[string]
	q.Push(5, 1, "low")
	q.Push(1, 2, "high-1")
	q.Push(1, 3, "high-2")
	q.Push(3, 4, "mid")

	want := []string{"high-1", "high-2", "mid", "low"}
	for _, w := range want {
		got := q.Pop().Item
		if got != w {
			t.Fatalf("expected %q, got %q", w, got)
		}
	}
}
