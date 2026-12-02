package desim

import "testing"

func BenchmarkTimeouts(b *testing.B) {
	env := New()
	defer env.Close()

	env.Go(func(p *Process) error {
		for i := 0; i < b.N; i++ {
			if err := p.Timeout(1); err != nil {
				return err
			}
		}
		return nil
	})

	b.ResetTimer()
	if err := env.Run(); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkResourceAcquireRelease(b *testing.B) {
	env := New()
	defer env.Close()

	res := NewResource(env, 1)
	env.Go(func(p *Process) error {
		for i := 0; i < b.N; i++ {
			req, err := res.Acquire(p)
			if err != nil {
				return err
			}
			if err := p.Timeout(1); err != nil {
				req.Release()
				return err
			}
			req.Release()
		}
		return nil
	})

	b.ResetTimer()
	if err := env.Run(); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkStoreProducerConsumer(b *testing.B) {
	env := New()
	defer env.Close()

	st := NewStore[int](env, 4)
	env.Go(func(p *Process) error {
		for i := 0; i < b.N; i++ {
			if err := st.Put(p, i); err != nil {
				return err
			}
		}
		return nil
	})
	env.Go(func(p *Process) error {
		for i := 0; i < b.N; i++ {
			if _, err := st.Get(p); err != nil {
				return err
			}
		}
		return nil
	})

	b.ResetTimer()
	if err := env.Run(); err != nil {
		b.Fatal(err)
	}
}
