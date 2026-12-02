// Gas Station Refueling — idiomatic Go port of the classic SimPy Gas Station example:
// https://simpy.readthedocs.io/en/latest/examples/index.html
//
// Models a gas station with a shared Resource of fuel pumps and a Container
// representing the underground fuel tank, replenished by a tanker truck whenever
// the level drops below a threshold.
package main

import (
	"fmt"
	"log"
	"math/rand/v2"

	"github.com/graemenewlands/desim"
)

const (
	gasStationSize = 200.0 // liters
	threshold      = 25.0  // % of tank capacity
	fuelTankSize   = 50.0  // car tank size (liters)
	refuelSpeed    = 2.0   // liters / second
	tankTruckTime  = 300.0 // seconds for tanker truck to arrive
	simTime        = 1000.0
)

func main() {
	rng := rand.New(rand.NewPCG(42, 3))
	env := desim.New()
	defer env.Close()

	pumps := desim.NewResource(env, 2)
	fuelTank := desim.NewContainer(env, gasStationSize, gasStationSize)
	tankStats := desim.TrackContainer(fuelTank)

	// Tanker truck monitor checks tank level every 10 seconds.
	env.Go(func(p *desim.Process) error {
		for {
			if fuelTank.Level()/fuelTank.Capacity()*100 < threshold {
				fmt.Printf("%6.1f Calling tank truck (fuel=%.1fL)\n", p.Now(), fuelTank.Level())
				truck := env.Go(func(tp *desim.Process) error {
					if err := tp.Timeout(tankTruckTime); err != nil {
						return err
					}
					amount := fuelTank.Capacity() - fuelTank.Level()
					fmt.Printf("%6.1f Tank truck arrived, refilling %.1fL\n", tp.Now(), amount)
					return fuelTank.Put(tp, amount)
				})
				if err := p.Await(truck); err != nil {
					return err
				}
			}
			if err := p.Timeout(10); err != nil {
				return err
			}
		}
	})

	// Car generator.
	env.Go(func(p *desim.Process) error {
		for i := 0; ; i++ {
			delay := 30.0 + rng.Float64()*270.0
			if err := p.Timeout(delay); err != nil {
				return err
			}
			id := i
			env.Go(func(cp *desim.Process) error {
				carTankLevel := 5.0 + rng.Float64()*20.0
				start := cp.Now()

				req, err := pumps.Acquire(cp)
				if err != nil {
					return err
				}
				defer req.Release()

				litersRequired := fuelTankSize - carTankLevel
				if err := fuelTank.Get(cp, litersRequired); err != nil {
					return err
				}
				if err := cp.Timeout(litersRequired / refuelSpeed); err != nil {
					return err
				}
				fmt.Printf("%6.1f Car %d refueled %.1fL in %.1fs\n", cp.Now(), id, litersRequired, cp.Now()-start)
				return nil
			})
		}
	})

	if err := env.RunUntil(simTime); err != nil {
		log.Fatal(err)
	}

	fmt.Printf("\nFuel tank stats: avgLevel=%.1fL min=%.1fL refills=%d carsRefueled=%d\n",
		tankStats.AvgLevel(), tankStats.MinLevel(), tankStats.Puts(), tankStats.Gets())
}
