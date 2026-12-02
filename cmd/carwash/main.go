// Carwash — idiomatic Go port of the classic SimPy Carwash example:
// https://simpy.readthedocs.io/en/latest/examples/index.html
//
// A carwash has a limited number of washing machines; cars arrive periodically
// and wait for a free bay.
package main

import (
	"fmt"
	"log"
	"math/rand/v2"

	"github.com/graemenewlands/desim"
)

const (
	numMachines = 2
	washTime    = 5.0
	tInter      = 7.0
	simTime     = 25.0
)

func washCar(env *desim.Environment, machines *desim.Resource, rng *rand.Rand, id int) {
	env.Go(func(p *desim.Process) error {
		fmt.Printf("Car %d arrives at the carwash at %.2f.\n", id, p.Now())
		req, err := machines.Acquire(p)
		if err != nil {
			return err
		}
		defer req.Release()

		fmt.Printf("Car %d enters the carwash at %.2f.\n", id, p.Now())
		if err := p.Timeout(washTime); err != nil {
			return err
		}
		dirtRemoved := 50 + rng.IntN(50)
		fmt.Printf("Car %d removed %d%% of dirt and leaves at %.2f.\n", id, dirtRemoved, p.Now())
		return nil
	})
}

func main() {
	rng := rand.New(rand.NewPCG(42, 2))
	env := desim.New()
	defer env.Close()

	machines := desim.NewResource(env, numMachines)
	stats := desim.TrackResource(machines)

	// Initial 4 cars waiting at opening time.
	for i := 1; i <= 4; i++ {
		washCar(env, machines, rng, i)
	}

	// Ongoing arrivals.
	env.Go(func(p *desim.Process) error {
		for id := 5; ; id++ {
			delay := (tInter - 2) + rng.Float64()*4
			if err := p.Timeout(delay); err != nil {
				return err
			}
			washCar(env, machines, rng, id)
		}
	})

	if err := env.RunUntil(simTime); err != nil {
		log.Fatal(err)
	}

	fmt.Printf("\nCarwash stats: washed=%d utilization=%.1f%% avgQueue=%.2f maxQueue=%d\n",
		stats.Granted(), stats.Utilization()*100, stats.AvgQueueLen(), stats.MaxQueueLen())
}
