// Package desim provides an idiomatic, deterministic discrete-event simulation
// (DES) framework for Go inspired by Python's [SimPy].
//
// For background on discrete-event simulation concepts and the original Python
// design that inspired this package, see the [SimPy documentation] and the
// [SimPy repository] (MIT License, Team SimPy).
//
// # Execution Model
//
// Each simulation process runs in its own goroutine coordinated in strict lockstep
// with the [Environment] event loop. At most one goroutine executes simulation logic
// at any moment, guaranteeing 100% deterministic execution and zero data races while
// allowing normal Go control flow, helper functions, error returns, and defer cleanup.
//
// Always pair [New] with `defer env.Close()` so that any processes still parked when
// a time-bounded [Environment.RunUntil] finishes are unwound cleanly without leaking
// goroutines.
//
// # Core Primitives
//
//   - [Environment] and [RealtimeEnvironment] drive the simulation clock and event queue.
//   - [Process] and [ResultProcess] model active simulation entities spawned via [Environment.Go]
//     and [GoResult]. Processes suspend via [Process.Timeout], [Process.Await], [Process.AwaitAny],
//     and [Process.AwaitAll], and can be interrupted via [Process.Interrupt].
//   - [BasicEvent], [ValueEvent], [Timeout], and [Condition] ([Environment.AllOf] / [Environment.AnyOf])
//     compose arbitrary event synchronization patterns.
//
// # Resources & Monitoring
//
//   - Shared slot resources: [Resource], [PriorityResource], and [PreemptiveResource],
//     supporting both blocking [Resource.Acquire] and reneging via [Resource.Request] + [Process.AwaitAny]
//     with idempotent `defer req.Release()`.
//   - Homogeneous levels: [Container].
//   - Generic object stores: [Store], [PriorityStore], and [FilterStore].
//   - Opt-in zero-overhead stats collectors: [TrackResource], [TrackContainer], and [TrackStore].
//
// [SimPy]: https://simpy.readthedocs.io/
// [SimPy documentation]: https://simpy.readthedocs.io/en/latest/
// [SimPy repository]: https://gitlab.com/team-simpy/simpy
package desim
