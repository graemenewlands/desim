// OPS5-Controlled Smart Repair & Inventory Shop — demonstrates integrating
// desim (discrete-event simulation) with github.com/graemenewlands/ops5
// (Rete production rule engine).
//
// desim handles virtual time, stochastic arrivals, preemptive technician slots,
// and spare-parts inventory capacity, while ops5 declarative rules decide:
//   - Triage priority, preemption, and parts allocation based on severity & live queue depth
//   - Automatic spare-parts restock orders whenever mirrored inventory drops below threshold
package main

import (
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"time"

	"github.com/graemenewlands/desim"
	"github.com/graemenewlands/ops5/pkg/engine"
	"github.com/graemenewlands/ops5/pkg/model"
)

// Breakdown is asserted by a desim machine process into OPS5 Working Memory.
type Breakdown struct {
	ID       int
	Severity string // "critical" or "normal"
}

// Dispatch is derived by OPS5 triage rules and unmarshaled back into the waiting desim process.
type Dispatch struct {
	ID       int
	Priority int
	Preempt  bool
	Parts    float64
	Policy   string
}

// ReorderParts is asserted by an OPS5 inventory rule and handled via Bridge.OnCommand.
type ReorderParts struct {
	Amount float64
}

func (ReorderParts) OPS5ClassName() string { return "reorder-parts" }

const dispatchRules = `
(literalize breakdown id severity)
(literalize dispatch id priority preempt parts policy)
(literalize reorder-parts amount)

; Critical breakdowns get priority 1, preempt active lower-priority repairs, and draw 2 parts.
(p triage-critical
   <b> (breakdown ^id <id> ^severity "critical")
 -->
   (remove <b>)
   (make dispatch ^id <id> ^priority 1 ^preempt true ^parts 2.0 ^policy "critical-preempt")
)

; Normal breakdowns when the technician queue is already backed up (>= 2 waiting)
; are deprioritized so urgent work clears first.
(p triage-normal-congested
   <b> (breakdown ^id <id> ^severity "normal")
   (tech-pool ^queued >= 2)
 -->
   (remove <b>)
   (make dispatch ^id <id> ^priority 3 ^preempt false ^parts 1.0 ^policy "normal-deferred")
)

; Normal breakdowns under normal shop load get standard priority 2.
(p triage-normal-standard
   <b> (breakdown ^id <id> ^severity "normal")
   (tech-pool ^queued < 2)
 -->
   (remove <b>)
   (make dispatch ^id <id> ^priority 2 ^preempt false ^parts 1.0 ^policy "normal-standard")
)

; Whenever mirrored spare-parts inventory drops to <= 3 and no restock truck is en route,
; OPS5 triggers a restock command that spawns a desim delivery truck process.
(p reorder-parts-low
   <i> (inventory ^level <= 3.0 ^restocking false)
 -->
   (modify <i> ^restocking true)
   (make reorder-parts ^amount 7.0)
)
`

type simSummary struct {
	Repaired         int
	Preemptions      int
	RestocksOrdered  int
	RestocksArrived  int
	PolicyCounts     map[string]int
	TechUtilization  float64
	TechAvgWait      float64
	AvgInventory     float64
	MinInventory     float64
	TotalRuleFirings int
}

func runSimulation(seed uint64, numBreakdowns int, verbose bool) (*simSummary, error) {
	rng := rand.New(rand.NewPCG(seed, 99))
	epoch := time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC)

	env := desim.New()
	defer env.Close()

	tae := engine.NewTimeAwareEngine()
	tae.SetWatchLevel(0)

	// Bridge synchronizes ops5's clock to desim's virtual clock (1.0 sim unit = 1 minute).
	bridge := NewBridge(env, tae, epoch, time.Minute)

	// Physical shop resources modeled in desim.
	technicians := desim.NewPreemptiveResource(env, 2)
	techStats := desim.TrackResource(technicians)

	spareParts := desim.NewContainer(env, 10, 10)
	invStats := desim.TrackContainer(spareParts)

	restocking := false
	bridge.MirrorResource(technicians, "tech-pool")
	bridge.MirrorContainer(spareParts, "inventory", func() map[string]model.Value {
		return map[string]model.Value{"restocking": model.NewBoolean(restocking)}
	})

	if err := tae.LoadScript(dispatchRules); err != nil {
		return nil, fmt.Errorf("load OPS5 rules: %w", err)
	}

	summary := &simSummary{
		PolicyCounts: make(map[string]int),
	}

	// OPS5 → desim command handler: spawn a delivery truck whenever OPS5 asserts (reorder-parts).
	// Note: OnCommand runs inside wm.Listener while ops5's engine lock is held, so we schedule
	// work via env.Go (never calling tae methods synchronously inside OnCommand).
	bridge.OnCommand("reorder-parts", func(wme *model.WME) {
		var cmd ReorderParts
		if err := model.UnmarshalWME(wme, &cmd); err != nil {
			return
		}
		restocking = true
		summary.RestocksOrdered++
		tag := wme.Timetag

		env.Go(func(p *desim.Process) error {
			// Clean up the consumed command WME once control returns to desim.
			_, _ = tae.Remove(tag)
			if verbose {
				fmt.Printf("[%s] OPS5 ordered %.0f spare parts (inv=%.0f)\n",
					tae.CurrentTime().Format("15:04"), cmd.Amount, spareParts.Level())
			}
			if err := p.Timeout(12.0); err != nil {
				return err
			}
			restocking = false
			if err := spareParts.Put(p, cmd.Amount); err != nil {
				return err
			}
			summary.RestocksArrived++
			if verbose {
				fmt.Printf("[%s] Supplier truck delivered %.0f parts (inv=%.0f)\n",
					tae.CurrentTime().Format("15:04"), cmd.Amount, spareParts.Level())
			}
			return nil
		})
	})

	// Breakdown arrival generator in desim.
	env.Go(func(p *desim.Process) error {
		for i := 1; i <= numBreakdowns; i++ {
			id := i
			severity := "normal"
			if rng.Float64() < 0.30 {
				severity = "critical"
			}

			env.Go(func(mp *desim.Process) error {
				// Ask OPS5 triage rules how to dispatch this breakdown.
				decision, err := AwaitDecision[Dispatch](
					bridge, mp, Breakdown{ID: id, Severity: severity}, "dispatch", "id", id,
				)
				if err != nil {
					return err
				}
				summary.PolicyCounts[decision.Policy]++

				if verbose {
					fmt.Printf("[%s] Job #%02d (%-8s) -> OPS5 policy=%-16s prio=%d preempt=%v parts=%.0f (q=%d inv=%.0f)\n",
						tae.CurrentTime().Format("15:04"), id, severity,
						decision.Policy, decision.Priority, decision.Preempt, decision.Parts,
						technicians.QueueLen(), spareParts.Level())
				}

				// Reserve spare parts before tying up a technician.
				if err := spareParts.Get(mp, decision.Parts); err != nil {
					return err
				}

				// Perform repair; if preempted by a critical breakdown, re-acquire and finish remaining work.
				remaining := 8.0 + rng.Float64()*8.0
				for remaining > 0 {
					req, err := technicians.Acquire(mp, decision.Priority, decision.Preempt)
					if err != nil {
						return err
					}
					start := mp.Now()
					err = mp.Timeout(remaining)
					req.Release()

					var pe *desim.PreemptedError
					if errors.As(err, &pe) {
						remaining -= mp.Now() - start
						if verbose {
							fmt.Printf("[%s] Job #%02d PREEMPTED (%.1fm remaining)\n",
								tae.CurrentTime().Format("15:04"), id, remaining)
						}
						continue
					}
					if err != nil {
						return err
					}
					remaining = 0
				}

				summary.Repaired++
				return nil
			})

			// Exponential inter-arrival time (mean 4 minutes).
			if err := p.Timeout(rng.ExpFloat64() * 4.0); err != nil {
				return err
			}
		}
		return nil
	})

	if err := env.Run(); err != nil {
		return nil, err
	}

	summary.Preemptions = techStats.Preempted()
	summary.TechUtilization = techStats.Utilization()
	summary.TechAvgWait = techStats.AvgWait()
	summary.AvgInventory = invStats.AvgLevel()
	summary.MinInventory = invStats.MinLevel()
	summary.TotalRuleFirings = tae.CycleCount()
	return summary, nil
}

func main() {
	summary, err := runSimulation(42, 15, true)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Printf("\n=== Simulation Summary ===\n")
	fmt.Printf("Jobs repaired:     %d\n", summary.Repaired)
	fmt.Printf("OPS5 rule firings: %d\n", summary.TotalRuleFirings)
	fmt.Printf("Policies applied:  %v\n", summary.PolicyCounts)
	fmt.Printf("Preemptions:       %d\n", summary.Preemptions)
	fmt.Printf("Restocks:          ordered=%d arrived=%d\n", summary.RestocksOrdered, summary.RestocksArrived)
	fmt.Printf("Technicians:       utilization=%.1f%% avgWait=%.2fm\n",
		summary.TechUtilization*100, summary.TechAvgWait)
	fmt.Printf("Spare parts inv:   avg=%.2f min=%.0f\n",
		summary.AvgInventory, summary.MinInventory)
}
