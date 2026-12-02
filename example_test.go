package desim_test

import (
	"errors"
	"fmt"

	"github.com/graemenewlands/desim"
)

func ExampleEnvironment() {
	env := desim.New()
	defer env.Close()

	env.Go(func(p *desim.Process) error {
		fmt.Printf("t=%.0f: parked\n", p.Now())
		if err := p.Timeout(5); err != nil {
			return err
		}
		fmt.Printf("t=%.0f: driving\n", p.Now())
		if err := p.Timeout(2); err != nil {
			return err
		}
		fmt.Printf("t=%.0f: arrived\n", p.Now())
		return nil
	})

	_ = env.Run()
	// Output:
	// t=0: parked
	// t=5: driving
	// t=7: arrived
}

func ExampleResource_reneging() {
	env := desim.New()
	defer env.Close()

	counter := desim.NewResource(env, 1)

	// First customer holds the counter from t=0 to t=10.
	env.Go(func(p *desim.Process) error {
		req, err := counter.Acquire(p)
		if err != nil {
			return err
		}
		defer req.Release()
		return p.Timeout(10)
	})

	// Second customer arrives at t=1 and will only wait 3 time units.
	env.Go(func(p *desim.Process) error {
		if err := p.Timeout(1); err != nil {
			return err
		}
		req := counter.Request()
		defer req.Release() // cancels queued request on timeout, releases slot if granted

		winner, err := p.AwaitAny(req, env.Timeout(3))
		if err != nil {
			return err
		}
		if winner != req {
			fmt.Printf("t=%.0f: reneged\n", p.Now())
			return nil
		}
		fmt.Printf("t=%.0f: served\n", p.Now())
		return p.Timeout(2)
	})

	_ = env.Run()
	// Output:
	// t=4: reneged
}

func ExampleProcess_Interrupt() {
	env := desim.New()
	defer env.Close()

	worker := env.Go(func(p *desim.Process) error {
		err := p.Timeout(10)
		if errors.Is(err, desim.ErrInterrupted) {
			var ie *desim.InterruptError
			if errors.As(err, &ie) {
				fmt.Printf("t=%.0f: interrupted (%v)\n", p.Now(), ie.Cause)
			}
			return nil
		}
		return err
	})

	env.Go(func(p *desim.Process) error {
		if err := p.Timeout(3); err != nil {
			return err
		}
		return worker.Interrupt("maintenance")
	})

	_ = env.Run()
	// Output:
	// t=3: interrupted (maintenance)
}

func ExampleFilterStore() {
	type order struct {
		ID   int
		Kind string
	}

	env := desim.New()
	defer env.Close()

	queue := desim.NewFilterStore[order](env, desim.Unbounded)

	env.Go(func(p *desim.Process) error {
		_ = queue.Put(p, order{ID: 1, Kind: "standard"})
		_ = queue.Put(p, order{ID: 2, Kind: "express"})
		return nil
	})

	env.Go(func(p *desim.Process) error {
		o, err := queue.Get(p, func(o order) bool { return o.Kind == "express" })
		if err != nil {
			return err
		}
		fmt.Printf("got order %d (%s)\n", o.ID, o.Kind)
		return nil
	})

	_ = env.Run()
	// Output:
	// got order 2 (express)
}
