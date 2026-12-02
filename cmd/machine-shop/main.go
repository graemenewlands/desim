// Machine Shop — idiomatic Go port of the classic SimPy Machine Shop example:
// https://simpy.readthedocs.io/en/latest/examples/index.html
//
// Machines produce parts and occasionally break down (via Process.Interrupt).
// A single repairman (PreemptiveResource) repairs broken machines (priority 1,
// preempt=true), preempting lower-priority background jobs (priority 2).
package main

import (
	"errors"
	"fmt"
	"log"
	"math/rand/v2"

	"github.com/graemenewlands/desim"
)

const (
	ptMean      = 10.0 // avg processing time per part (minutes)
	ptSigma     = 2.0
	mttf        = 300.0 // mean time to failure (minutes)
	repairTime  = 30.0  // minutes to repair a machine
	jobDuration = 30.0  // duration of other background jobs
	numMachines = 5
	simTime     = 4 * 7 * 24 * 60.0 // 4 weeks in minutes
)

type machine struct {
	name       string
	partsMade  int
	broken     bool
	proc       *desim.Process
}

func main() {
	rng := rand.New(rand.NewPCG(42, 4))
	env := desim.New()
	defer env.Close()

	repairman := desim.NewPreemptiveResource(env, 1)
	rStats := desim.TrackResource(repairman)

	machines := make([]*machine, numMachines)
	for i := 0; i < numMachines; i++ {
		m := &machine{name: fmt.Sprintf("Machine %d", i)}
		machines[i] = m

		// Machine working process.
		m.proc = env.Go(func(p *desim.Process) error {
			for {
				doneIn := ptMean + rng.NormFloat64()*ptSigma
				if doneIn < 1 {
					doneIn = 1
				}
				for doneIn > 0 {
					start := p.Now()
					err := p.Timeout(doneIn)
					if errors.Is(err, desim.ErrInterrupted) {
						m.broken = true
						doneIn -= p.Now() - start // remaining work on current part

						// Request repairman with high priority (1) and preemption enabled.
						req, err := repairman.Acquire(p, 1, true)
						if err != nil {
							return err
						}
						err = p.Timeout(repairTime)
						req.Release()
						if err != nil {
							return err
						}
						m.broken = false
						continue
					}
					if err != nil {
						return err
					}
					doneIn = 0
				}
				m.partsMade++
			}
		})

		// Random breakdown generator for this machine.
		env.Go(func(p *desim.Process) error {
			for {
				ttf := rng.ExpFloat64() * mttf
				if err := p.Timeout(ttf); err != nil {
					return err
				}
				if !m.broken {
					_ = m.proc.Interrupt("breakdown")
				}
			}
		})
	}

	// Repairman's lower-priority background jobs (can be preempted by breakdowns).
	otherJobsDone := 0
	env.Go(func(p *desim.Process) error {
		for {
			doneIn := jobDuration
			for doneIn > 0 {
				req, err := repairman.Acquire(p, 2, false)
				if err != nil {
					return err
				}
				start := p.Now()
				err = p.Timeout(doneIn)
				req.Release()

				var pe *desim.PreemptedError
				if errors.As(err, &pe) {
					doneIn -= p.Now() - start
					continue
				}
				if err != nil {
					return err
				}
				doneIn = 0
			}
			otherJobsDone++
		}
	})

	if err := env.RunUntil(simTime); err != nil {
		log.Fatal(err)
	}

	fmt.Printf("Machine shop results after %.0f weeks:\n", simTime/(7*24*60))
	for _, m := range machines {
		fmt.Printf("  %s made %d parts\n", m.name, m.partsMade)
	}
	fmt.Printf("Repairman: backgroundJobs=%d preemptions=%d utilization=%.1f%%\n",
		otherJobsDone, rStats.Preempted(), rStats.Utilization()*100)
}
