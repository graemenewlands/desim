package desim

import (
	"fmt"
	"math"
	"time"
)

// RealtimeOption configures a RealtimeEnvironment.
type RealtimeOption func(*RealtimeEnvironment)

// WithFactor sets how many wall-clock seconds correspond to 1.0 simulation time unit (default 1.0).
func WithFactor(factor float64) RealtimeOption {
	return func(rt *RealtimeEnvironment) {
		if factor <= 0 || math.IsNaN(factor) || math.IsInf(factor, 0) {
			panic("desim: realtime factor must be positive and finite")
		}
		rt.factor = factor
	}
}

// WithStrict controls whether falling behind wall-clock schedule by more than factor
// returns ErrBehindSchedule (default true, matching SimPy's RealtimeEnvironment).
func WithStrict(strict bool) RealtimeOption {
	return func(rt *RealtimeEnvironment) {
		rt.strict = strict
	}
}

// RealtimeEnvironment executes simulation events synchronized to wall-clock time,
// mirroring simpy.rt.RealtimeEnvironment. Embeds *Environment so it can be used with
// all standard desim processes and resources (pass rt.Environment to resource constructors).
type RealtimeEnvironment struct {
	*Environment

	factor    float64
	strict    bool
	simStart  float64
	realStart time.Time

	nowFn   func() time.Time
	sleepFn func(time.Duration)
}

// NewRealtime creates a RealtimeEnvironment paced to wall-clock time.
// Pass EnvOption values via envOpts (e.g., WithInitialTime) and RealtimeOption values
// (WithFactor, WithStrict) via rtOpts.
func NewRealtime(rtOpts []RealtimeOption, envOpts ...EnvOption) *RealtimeEnvironment {
	env := New(envOpts...)
	rt := &RealtimeEnvironment{
		Environment: env,
		factor:      1.0,
		strict:      true,
		simStart:    env.now,
		nowFn:       time.Now,
		sleepFn:     time.Sleep,
	}
	for _, opt := range rtOpts {
		if opt != nil {
			opt(rt)
		}
	}
	rt.realStart = rt.nowFn()
	return rt
}

// Factor returns the wall-clock seconds per simulation time unit.
func (rt *RealtimeEnvironment) Factor() float64 { return rt.factor }

// Strict reports whether strict deadline enforcement is enabled.
func (rt *RealtimeEnvironment) Strict() bool { return rt.strict }

// Sync resets the realtime reference clock to the current wall-clock and simulation times.
// Useful after an expensive setup phase before calling Run or RunUntil.
func (rt *RealtimeEnvironment) Sync() {
	rt.simStart = rt.now
	rt.realStart = rt.nowFn()
}

// Step waits until wall-clock time catches up to the next scheduled event's target time,
// then processes that event. In strict mode, returns an error wrapping ErrBehindSchedule
// if execution fell behind by more than factor seconds.
func (rt *RealtimeEnvironment) Step() error {
	if rt.closed {
		return ErrClosed
	}
	nextTime := rt.Peek()
	if math.IsInf(nextTime, 1) {
		return ErrEmptySchedule
	}

	simDelta := nextTime - rt.simStart
	realDelta := rt.nowFn().Sub(rt.realStart).Seconds()
	targetDelta := simDelta * rt.factor
	waitSec := targetDelta - realDelta

	if waitSec > 0 {
		rt.sleepFn(time.Duration(waitSec * float64(time.Second)))
	} else if rt.strict && (-waitSec) > rt.factor {
		return fmt.Errorf("%w: %.4fs behind at sim time %g", ErrBehindSchedule, -waitSec, nextTime)
	}

	return rt.Environment.Step()
}

// Run executes scheduled events in real time until the event queue empties or an error occurs.
func (rt *RealtimeEnvironment) Run() error {
	if rt.closed {
		return ErrClosed
	}
	for {
		err := rt.Step()
		if err == ErrEmptySchedule {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// RunUntil advances the realtime simulation up to simulation time until.
func (rt *RealtimeEnvironment) RunUntil(until float64) error {
	if rt.closed {
		return ErrClosed
	}
	if math.IsNaN(until) || until < rt.now {
		return ErrInvalidUntil
	}
	if until == rt.now {
		return nil
	}

	stopped := false
	stopEv := &baseEvent{}
	stopEv.init(rt.Environment, stopEv, "stop")
	stopEv.addCallback(func(Event) {
		stopped = true
	})
	_ = stopEv.succeed(PriorityUrgent, until-rt.now)

	for !stopped {
		if err := rt.Step(); err != nil {
			return err
		}
	}
	return nil
}

// RunUntilEvent runs the realtime simulation until target is processed.
func (rt *RealtimeEnvironment) RunUntilEvent(target Event) error {
	if rt.closed {
		return ErrClosed
	}
	if target == nil {
		return rt.Run()
	}
	if target.Env() != rt.Environment {
		panic("desim: RunUntilEvent target belongs to a different environment")
	}
	if target.Processed() {
		if !target.OK() && !target.base().defused {
			return target.Err()
		}
		return nil
	}

	done := false
	target.base().addCallback(func(Event) {
		done = true
	})

	for !done {
		err := rt.Step()
		if err == ErrEmptySchedule {
			return ErrEventNotTriggered
		}
		if err != nil {
			return err
		}
	}
	return nil
}
