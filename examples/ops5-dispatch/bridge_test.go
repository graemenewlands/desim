package main

import (
	"reflect"
	"testing"
)

func TestOPS5DispatchSimulationAndDeterminism(t *testing.T) {
	s1, err := runSimulation(42, 15, false)
	if err != nil {
		t.Fatalf("runSimulation failed: %v", err)
	}
	if s1.Repaired != 15 {
		t.Fatalf("expected all 15 jobs repaired, got %d", s1.Repaired)
	}
	if s1.RestocksOrdered == 0 || s1.RestocksArrived != s1.RestocksOrdered {
		t.Fatalf("expected OPS5 inventory rules to trigger & complete restocks, got ordered=%d arrived=%d",
			s1.RestocksOrdered, s1.RestocksArrived)
	}
	if s1.TotalRuleFirings < 15 {
		t.Fatalf("expected at least 15 OPS5 rule firings, got %d", s1.TotalRuleFirings)
	}
	if s1.PolicyCounts["critical-preempt"] == 0 || s1.PolicyCounts["normal-standard"] == 0 {
		t.Fatalf("expected multiple OPS5 triage policies to fire, got %v", s1.PolicyCounts)
	}

	// Verify 100% determinism across repeated runs with the same seed.
	s2, err := runSimulation(42, 15, false)
	if err != nil {
		t.Fatalf("second runSimulation failed: %v", err)
	}
	if !reflect.DeepEqual(s1, s2) {
		t.Fatalf("simulation was not deterministic:\nrun1=%+v\nrun2=%+v", s1, s2)
	}
}
