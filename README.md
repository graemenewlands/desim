# desim

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Go Reference](https://pkg.go.dev/badge/github.com/graemenewlands/desim.svg)](https://pkg.go.dev/github.com/graemenewlands/desim)

An idiomatic, zero-dependency Go port of [SimPy](https://simpy.readthedocs.io/) ([source repository](https://gitlab.com/team-simpy/simpy)) for process-based discrete-event simulation (DES).

> **Inspired by SimPy:** `desim` is a clean-room Go reimplementation of the process, event, and resource abstractions pioneered by Python's [SimPy](https://simpy.readthedocs.io/) (Team SimPy, MIT License). If you're new to process-based discrete-event simulation, the [SimPy documentation](https://simpy.readthedocs.io/en/latest/) and [SimPy examples](https://simpy.readthedocs.io/en/latest/examples/index.html) are an excellent conceptual companion to this library.

## How `desim` Replaces Python's `yield`

In SimPy, a process is a Python generator that suspends via `yield event` and returns control to a single-threaded event loop.

`desim` models each process as a **lockstep goroutine** coordinated with the event loop via unbuffered channel handoffs:
- **100% deterministic & race-free**: at most one goroutine executes simulation logic at any instant (verified under `go test -race`).
- **Idiomatic Go ergonomics**: write normal sequential Go with `for` loops, helper functions, `error` returns, and `defer req.Release()`.
- **Zero goroutine leaks**: `defer env.Close()` cleanly unwinds any still-parked processes via `runtime.Goexit()` (still executing every `defer`), while `env.RunUntil(t)` remains freely pausable and resumable.

## SimPy → `desim` Quick Reference

| SimPy (Python) | `desim` (Go) |
|---|---|
| `env = simpy.Environment()` | `env := desim.New(); defer env.Close()` |
| `env.process(fn(env))` | `env.Go(func(p *desim.Process) error { ... })` |
| `yield env.timeout(5)` | `err := p.Timeout(5)` |
| `yield ev` | `err := p.Await(ev)` |
| `yield ev1 \| ev2` | `winner, err := p.AwaitAny(ev1, ev2)` |
| `yield ev1 & ev2` | `err := p.AwaitAll(ev1, ev2)` |
| `proc.interrupt(cause)` | `proc.Interrupt(cause)` → `*desim.InterruptError` (`errors.Is(err, desim.ErrInterrupted)`) |
| `with res.request() as req: yield req` | `req, err := res.Acquire(p); defer req.Release()` |
| `with res.request() as req: yield req \| timeout` | `req := res.Request(); defer req.Release(); w, err := p.AwaitAny(req, env.Timeout(5))` |
| `simpy.PriorityResource` | `desim.NewPriorityResource(env, cap)` |
| `simpy.PreemptiveResource` | `desim.NewPreemptiveResource(env, cap)` → `*desim.PreemptedError` |
| `simpy.Container` | `desim.NewContainer(env, cap, init)` |
| `simpy.Store` / `PriorityStore` / `FilterStore` | `desim.NewStore[T]`, `desim.NewPriorityStore[T]`, `desim.NewFilterStore[T]` |
| `simpy.rt.RealtimeEnvironment` | `desim.NewRealtime(...)` |
| Subclassing for monitoring | Opt-in zero-overhead observers & `TrackResource`, `TrackContainer`, `TrackStore` |

## Example

```go
env := desim.New()
defer env.Close()

counter := desim.NewResource(env, 1)
stats := desim.TrackResource(counter)

env.Go(func(p *desim.Process) error {
    req := counter.Request()
    defer req.Release() // cancels if timed out, releases if granted

    winner, err := p.AwaitAny(req, env.Timeout(3.0))
    if err != nil {
        return err
    }
    if winner != req {
        return nil // reneged
    }
    return p.Timeout(5.0)
})

if err := env.RunUntil(100); err != nil {
    log.Fatal(err)
}
fmt.Printf("utilization=%.1f%% avgWait=%.2f\n", stats.Utilization()*100, stats.AvgWait())
```

## Project Layout

`desim` follows the official [Go module layout](https://go.dev/doc/modules/layout):

```text
.
├── go.mod
├── doc.go                   # Package documentation (go doc / pkg.go.dev)
├── env.go                   # Environment and event loop
├── event.go                 # Event interface, BasicEvent, ValueEvent, Timeout, Condition
├── process.go               # Lockstep Process and ResultProcess
├── resource.go              # Resource, PriorityResource, PreemptiveResource
├── container.go             # Container
├── store.go                 # Store[T], PriorityStore[T], FilterStore[T]
├── realtime.go              # RealtimeEnvironment
├── monitor.go               # Opt-in stats collectors (TrackResource, TrackContainer, TrackStore)
├── errors.go                # Sentinel errors, InterruptError, PreemptedError
├── example_test.go          # Runnable, output-verified GoDoc examples
├── *_test.go                # Unit, race, goroutine-leak tests & benchmarks
├── internal/
│   └── queue/               # Private deterministic min-heap queues
├── cmd/
│   ├── bank-renege/         # Classic SimPy Bank Renege demo
│   ├── carwash/             # Classic SimPy Carwash demo
│   ├── gas-station/         # Classic SimPy Gas Station Refueling demo
│   └── machine-shop/        # Classic SimPy Machine Shop demo
└── examples/
    └── ops5-dispatch/       # Standalone submodule integrating desim + github.com/graemenewlands/ops5
```

## Running Tests, Benchmarks, and Demos

```bash
go test -race ./...
go test -bench=. -benchmem ./...

go run ./cmd/bank-renege
go run ./cmd/carwash
go run ./cmd/gas-station
go run ./cmd/machine-shop

# OPS5 production-rule integration demo (separate submodule so desim stays zero-dependency)
(cd examples/ops5-dispatch && go test -race ./... && go run .)
```

## License & Attribution

`desim` is released under the [MIT License](LICENSE).

`desim` is inspired by [SimPy](https://simpy.readthedocs.io/) ([gitlab.com/team-simpy/simpy](https://gitlab.com/team-simpy/simpy)), which is released under the MIT License (Copyright © Team SimPy). The classic simulation demos in `cmd/` are idiomatic Go adaptations of the scenarios in the [SimPy Examples](https://simpy.readthedocs.io/en/latest/examples/index.html).
