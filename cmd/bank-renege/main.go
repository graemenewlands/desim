// Bank Renege — idiomatic Go port of the classic SimPy Bank Renege example:
// https://simpy.readthedocs.io/en/latest/examples/index.html
//
// Customers arrive randomly at a single-counter bank with limited patience.
// If they wait longer than their patience, they renege (leave the queue).
package main

import (
	"fmt"
	"log"
	"math/rand/v2"

	"github.com/graemenewlands/desim"
)

const (
	numCustomers  = 10
	arrivalMean   = 10.0
	serviceMean   = 12.0
	minPatience   = 1.0
	maxPatience   = 3.0
)

func main() {
	rng := rand.New(rand.NewPCG(42, 1))
	env := desim.New()
	defer env.Close()

	counter := desim.NewResource(env, 1)
	stats := desim.TrackResource(counter)

	env.Go(func(p *desim.Process) error {
		for i := 0; i < numCustomers; i++ {
			id := i
			env.Go(func(cp *desim.Process) error {
				arrive := cp.Now()
				fmt.Printf("%7.4f Customer %02d: Here I am\n", arrive, id)

				req := counter.Request()
				defer req.Release() // cancels if reneged, releases if served

				patience := minPatience + rng.Float64()*(maxPatience-minPatience)
				winner, err := cp.AwaitAny(req, env.Timeout(patience))
				if err != nil {
					return err
				}

				wait := cp.Now() - arrive
				if winner == req {
					fmt.Printf("%7.4f Customer %02d: Waited %6.3f\n", cp.Now(), id, wait)
					serviceTime := rng.ExpFloat64() * serviceMean
					if err := cp.Timeout(serviceTime); err != nil {
						return err
					}
					fmt.Printf("%7.4f Customer %02d: Finished\n", cp.Now(), id)
				} else {
					fmt.Printf("%7.4f Customer %02d: RENEGED after %6.3f\n", cp.Now(), id, wait)
				}
				return nil
			})

			interArrival := rng.ExpFloat64() * arrivalMean
			if err := p.Timeout(interArrival); err != nil {
				return err
			}
		}
		return nil
	})

	if err := env.Run(); err != nil {
		log.Fatal(err)
	}

	fmt.Printf("\nSummary: served=%d reneged=%d utilization=%.1f%% avgWait=%.2f maxQueue=%d\n",
		stats.Granted(), stats.Canceled(), stats.Utilization()*100, stats.AvgWait(), stats.MaxQueueLen())
}
