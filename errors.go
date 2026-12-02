package desim

import (
	"errors"
	"fmt"
)

var (
	// ErrInterrupted is matched by errors.Is for any *InterruptError or *PreemptedError.
	ErrInterrupted = errors.New("desim: process interrupted")

	// ErrEmptySchedule is returned by Environment.Step when no events remain in the queue.
	ErrEmptySchedule = errors.New("desim: no scheduled events remaining")

	// ErrNegativeDelay is returned when a negative delay or invalid until time is given.
	ErrNegativeDelay = errors.New("desim: negative delay")

	// ErrInvalidUntil is returned when RunUntil is called with a time earlier than Now().
	ErrInvalidUntil = errors.New("desim: until time is before current simulation time")

	// ErrProcessTerminated is returned when interrupting a process that has already finished.
	ErrProcessTerminated = errors.New("desim: process has already terminated")

	// ErrSelfInterrupt is returned when a process attempts to interrupt itself.
	ErrSelfInterrupt = errors.New("desim: a process cannot interrupt itself")

	// ErrEventNotTriggered is returned by RunUntilEvent if the schedule empties before the event triggers.
	ErrEventNotTriggered = errors.New("desim: schedule emptied before target event triggered")

	// ErrAlreadyTriggered is returned when attempting to trigger an event more than once.
	ErrAlreadyTriggered = errors.New("desim: event already triggered")

	// ErrInvalidAmount is returned when a Container Put/Get is given a non-positive amount.
	ErrInvalidAmount = errors.New("desim: amount must be positive")

	// ErrClosed is returned when operating on a closed Environment.
	ErrClosed = errors.New("desim: environment is closed")

	// ErrBehindSchedule is returned by RealtimeEnvironment in strict mode when wall-clock time falls behind.
	ErrBehindSchedule = errors.New("desim: realtime simulation fell behind schedule")
)

// InterruptError is returned by blocking Process methods (Await, Timeout, Acquire, etc.)
// when another process calls Process.Interrupt(cause).
type InterruptError struct {
	Cause any
}

func (e *InterruptError) Error() string {
	if e.Cause == nil {
		return "desim: process interrupted"
	}
	return fmt.Sprintf("desim: process interrupted: %v", e.Cause)
}

// Is allows errors.Is(err, ErrInterrupted) to match *InterruptError.
func (e *InterruptError) Is(target error) bool {
	return target == ErrInterrupted
}

// Unwrap returns Cause if Cause implements error, allowing errors.Is and errors.As
// to inspect wrapped error causes.
func (e *InterruptError) Unwrap() error {
	if err, ok := e.Cause.(error); ok {
		return err
	}
	return nil
}

// PreemptedError is delivered as an interrupt cause when a process holding a
// PreemptiveResource is preempted by a higher-priority request.
// It matches errors.Is(err, ErrInterrupted) and can be extracted via errors.As.
type PreemptedError struct {
	By         *Process
	UsageSince float64
	Resource   *PreemptiveResource
}

func (e *PreemptedError) Error() string {
	return fmt.Sprintf("desim: preempted from resource (held since %g)", e.UsageSince)
}

// Is allows errors.Is(err, ErrInterrupted) to match *PreemptedError.
func (e *PreemptedError) Is(target error) bool {
	return target == ErrInterrupted
}
