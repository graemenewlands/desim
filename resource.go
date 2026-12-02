package desim

import "sort"

// ResourceAction describes a state transition on a Resource, PriorityResource, or PreemptiveResource.
type ResourceAction uint8

const (
	ResourceRequested ResourceAction = iota
	ResourceGranted
	ResourceReleased
	ResourceCanceled
	ResourcePreempted
)

func (a ResourceAction) String() string {
	switch a {
	case ResourceRequested:
		return "requested"
	case ResourceGranted:
		return "granted"
	case ResourceReleased:
		return "released"
	case ResourceCanceled:
		return "canceled"
	case ResourcePreempted:
		return "preempted"
	default:
		return "unknown"
	}
}

// ResourceEvent is emitted to opt-in resource observers when resource state changes.
type ResourceEvent struct {
	Time     float64
	Action   ResourceAction
	Count    int
	Capacity int
	QueueLen int
	WaitTime float64 // populated on ResourceGranted
	Request  *Request
}

// ObservableResource is implemented by Resource, PriorityResource, and PreemptiveResource,
// allowing stats collectors like TrackResource to attach uniformly.
type ObservableResource interface {
	Env() *Environment
	Count() int
	Capacity() int
	QueueLen() int
	AddObserver(fn func(ResourceEvent))
}

// Request represents a pending or granted slot request on a Resource, PriorityResource,
// or PreemptiveResource. It implements Event and supports idempotent Release().
type Request struct {
	baseEvent

	proc      *Process
	priority  int
	preempt   bool
	seqID     uint64
	createdAt float64
	grantedAt float64
	granted   bool
	released  bool
	preempted bool

	releaseFn func(*Request)
}

// Release frees the acquired resource slot if granted, or cancels the queued request
// if still waiting. Calling Release multiple times is a safe no-op, making it ideal
// for `defer req.Release()`.
func (r *Request) Release() {
	if r == nil || r.released || r.env.closing || r.env.closed {
		return
	}
	r.released = true
	if r.releaseFn != nil {
		r.releaseFn(r)
	}
}

// Granted reports whether this request currently holds (or held) a slot on the resource.
func (r *Request) Granted() bool { return r.granted }

// Preempted reports whether this request was forcibly evicted by a higher-priority request.
func (r *Request) Preempted() bool { return r.preempted }

// Proc returns the Process that created this request (may be nil if created outside a process).
func (r *Request) Proc() *Process { return r.proc }

// Priority returns the request's priority (0 for plain Resource; lower values = higher priority).
func (r *Request) Priority() int { return r.priority }

// CreatedAt returns the simulation time when the request was created.
func (r *Request) CreatedAt() float64 { return r.createdAt }

// UsageSince returns the simulation time when the request was granted (0 if not granted).
func (r *Request) UsageSince() float64 { return r.grantedAt }

// WaitTime returns how long the request waited before being granted (0 if not yet granted).
func (r *Request) WaitTime() float64 {
	if !r.granted && !r.preempted {
		return 0
	}
	return r.grantedAt - r.createdAt
}

// Resource is a shared resource with a fixed number of usage slots served in FIFO order.
type Resource struct {
	env       *Environment
	capacity  int
	users     []*Request
	queue     []*Request
	nextSeq   uint64
	observers []func(ResourceEvent)
}

// NewResource creates a FIFO Resource with the given positive capacity.
func NewResource(env *Environment, capacity int) *Resource {
	if env == nil {
		panic("desim: nil environment")
	}
	if capacity <= 0 {
		panic("desim: resource capacity must be positive")
	}
	return &Resource{
		env:      env,
		capacity: capacity,
	}
}

func (r *Resource) Env() *Environment { return r.env }
func (r *Resource) Capacity() int     { return r.capacity }
func (r *Resource) Count() int        { return len(r.users) }
func (r *Resource) QueueLen() int     { return len(r.queue) }

// Users returns a shallow copy of currently active requests holding slots.
func (r *Resource) Users() []*Request {
	out := make([]*Request, len(r.users))
	copy(out, r.users)
	return out
}

// Queue returns a shallow copy of currently queued requests waiting for a slot.
func (r *Resource) Queue() []*Request {
	out := make([]*Request, len(r.queue))
	copy(out, r.queue)
	return out
}

// AddObserver registers an opt-in callback invoked on resource state transitions.
func (r *Resource) AddObserver(fn func(ResourceEvent)) {
	if fn != nil {
		r.observers = append(r.observers, fn)
	}
}

func (r *Resource) emit(action ResourceAction, req *Request, wait float64) {
	if len(r.observers) == 0 {
		return
	}
	ev := ResourceEvent{
		Time:     r.env.now,
		Action:   action,
		Count:    len(r.users),
		Capacity: r.capacity,
		QueueLen: len(r.queue),
		WaitTime: wait,
		Request:  req,
	}
	for _, obs := range r.observers {
		obs(ev)
	}
}

// Request creates a Request event for a slot on the resource.
// Always pair with `defer req.Release()` to guarantee release or cancellation on timeout/interrupt.
func (r *Resource) Request() *Request {
	r.nextSeq++
	req := &Request{
		proc:      r.env.activeProcess,
		seqID:     r.nextSeq,
		createdAt: r.env.now,
		releaseFn: r.release,
	}
	req.init(r.env, req, "request")
	r.queue = append(r.queue, req)
	r.triggerPut()
	if !req.granted {
		r.emit(ResourceRequested, req, 0)
	}
	return req
}

// Acquire requests a slot and blocks p until granted (or interrupted).
// If p is interrupted while waiting, the queued request is automatically canceled.
func (r *Resource) Acquire(p *Process) (*Request, error) {
	req := r.Request()
	if err := p.Await(req); err != nil {
		req.Release()
		return nil, err
	}
	return req, nil
}

func (r *Resource) triggerPut() {
	for len(r.queue) > 0 && len(r.users) < r.capacity {
		req := r.queue[0]
		copy(r.queue, r.queue[1:])
		r.queue[len(r.queue)-1] = nil
		r.queue = r.queue[:len(r.queue)-1]

		r.users = append(r.users, req)
		req.granted = true
		req.grantedAt = r.env.now
		_ = req.baseEvent.succeed(PriorityNormal, 0)
		r.emit(ResourceGranted, req, req.grantedAt-req.createdAt)
	}
}

func (r *Resource) release(req *Request) {
	if removeRequest(&r.users, req) {
		r.emit(ResourceReleased, req, 0)
		r.triggerPut()
		return
	}
	if removeRequest(&r.queue, req) {
		r.emit(ResourceCanceled, req, 0)
	}
}

// PriorityResource is a shared resource whose waiting queue is served by priority
// (lower priority numbers are served first, FIFO among equal priorities).
type PriorityResource struct {
	env       *Environment
	capacity  int
	users     []*Request
	queue     []*Request
	nextSeq   uint64
	observers []func(ResourceEvent)
}

// NewPriorityResource creates a PriorityResource with the given positive capacity.
func NewPriorityResource(env *Environment, capacity int) *PriorityResource {
	if env == nil {
		panic("desim: nil environment")
	}
	if capacity <= 0 {
		panic("desim: resource capacity must be positive")
	}
	return &PriorityResource{
		env:      env,
		capacity: capacity,
	}
}

func (r *PriorityResource) Env() *Environment { return r.env }
func (r *PriorityResource) Capacity() int     { return r.capacity }
func (r *PriorityResource) Count() int        { return len(r.users) }
func (r *PriorityResource) QueueLen() int     { return len(r.queue) }

func (r *PriorityResource) Users() []*Request {
	out := make([]*Request, len(r.users))
	copy(out, r.users)
	return out
}

func (r *PriorityResource) Queue() []*Request {
	out := make([]*Request, len(r.queue))
	copy(out, r.queue)
	return out
}

func (r *PriorityResource) AddObserver(fn func(ResourceEvent)) {
	if fn != nil {
		r.observers = append(r.observers, fn)
	}
}

func (r *PriorityResource) emit(action ResourceAction, req *Request, wait float64) {
	if len(r.observers) == 0 {
		return
	}
	ev := ResourceEvent{
		Time:     r.env.now,
		Action:   action,
		Count:    len(r.users),
		Capacity: r.capacity,
		QueueLen: len(r.queue),
		WaitTime: wait,
		Request:  req,
	}
	for _, obs := range r.observers {
		obs(ev)
	}
}

// Request creates a prioritized slot Request (lower priority number = higher priority).
func (r *PriorityResource) Request(priority int) *Request {
	r.nextSeq++
	req := &Request{
		proc:      r.env.activeProcess,
		priority:  priority,
		seqID:     r.nextSeq,
		createdAt: r.env.now,
		releaseFn: r.release,
	}
	req.init(r.env, req, "priority_request")
	insertByPriority(&r.queue, req)
	r.triggerPut()
	if !req.granted {
		r.emit(ResourceRequested, req, 0)
	}
	return req
}

// Acquire requests a slot at the given priority and blocks p until granted (or interrupted).
func (r *PriorityResource) Acquire(p *Process, priority int) (*Request, error) {
	req := r.Request(priority)
	if err := p.Await(req); err != nil {
		req.Release()
		return nil, err
	}
	return req, nil
}

func (r *PriorityResource) triggerPut() {
	for len(r.queue) > 0 && len(r.users) < r.capacity {
		req := r.queue[0]
		copy(r.queue, r.queue[1:])
		r.queue[len(r.queue)-1] = nil
		r.queue = r.queue[:len(r.queue)-1]

		r.users = append(r.users, req)
		req.granted = true
		req.grantedAt = r.env.now
		_ = req.baseEvent.succeed(PriorityNormal, 0)
		r.emit(ResourceGranted, req, req.grantedAt-req.createdAt)
	}
}

func (r *PriorityResource) release(req *Request) {
	if removeRequest(&r.users, req) {
		r.emit(ResourceReleased, req, 0)
		r.triggerPut()
		return
	}
	if removeRequest(&r.queue, req) {
		r.emit(ResourceCanceled, req, 0)
	}
}

// PreemptiveResource extends PriorityResource by allowing higher-priority requests
// (with preempt=true) to evict lower-priority active users. Evicted processes are
// interrupted with a *PreemptedError (wrapped inside *InterruptError, matching errors.Is(err, ErrInterrupted)).
type PreemptiveResource struct {
	env       *Environment
	capacity  int
	users     []*Request
	queue     []*Request
	nextSeq   uint64
	observers []func(ResourceEvent)
}

// NewPreemptiveResource creates a PreemptiveResource with the given positive capacity.
func NewPreemptiveResource(env *Environment, capacity int) *PreemptiveResource {
	if env == nil {
		panic("desim: nil environment")
	}
	if capacity <= 0 {
		panic("desim: resource capacity must be positive")
	}
	return &PreemptiveResource{
		env:      env,
		capacity: capacity,
	}
}

func (r *PreemptiveResource) Env() *Environment { return r.env }
func (r *PreemptiveResource) Capacity() int     { return r.capacity }
func (r *PreemptiveResource) Count() int        { return len(r.users) }
func (r *PreemptiveResource) QueueLen() int     { return len(r.queue) }

func (r *PreemptiveResource) Users() []*Request {
	out := make([]*Request, len(r.users))
	copy(out, r.users)
	return out
}

func (r *PreemptiveResource) Queue() []*Request {
	out := make([]*Request, len(r.queue))
	copy(out, r.queue)
	return out
}

func (r *PreemptiveResource) AddObserver(fn func(ResourceEvent)) {
	if fn != nil {
		r.observers = append(r.observers, fn)
	}
}

func (r *PreemptiveResource) emit(action ResourceAction, req *Request, wait float64) {
	if len(r.observers) == 0 {
		return
	}
	ev := ResourceEvent{
		Time:     r.env.now,
		Action:   action,
		Count:    len(r.users),
		Capacity: r.capacity,
		QueueLen: len(r.queue),
		WaitTime: wait,
		Request:  req,
	}
	for _, obs := range r.observers {
		obs(ev)
	}
}

// Request creates a preemptive slot Request. Lower priority values have higher priority.
// If preempt is true and the resource is full, the lowest-priority active user (by
// SimPy's (priority, usageSince, !preempt) key) is evicted if its key is strictly worse.
func (r *PreemptiveResource) Request(priority int, preempt bool) *Request {
	r.nextSeq++
	req := &Request{
		proc:      r.env.activeProcess,
		priority:  priority,
		preempt:   preempt,
		seqID:     r.nextSeq,
		createdAt: r.env.now,
		releaseFn: r.release,
	}
	req.init(r.env, req, "preemptive_request")
	insertByPriority(&r.queue, req)
	r.triggerPut()
	if !req.granted {
		r.emit(ResourceRequested, req, 0)
	}
	return req
}

// Acquire requests a slot and blocks p until granted (or interrupted).
func (r *PreemptiveResource) Acquire(p *Process, priority int, preempt bool) (*Request, error) {
	req := r.Request(priority, preempt)
	if err := p.Await(req); err != nil {
		req.Release()
		return nil, err
	}
	return req, nil
}

// preemptKeyGreater reports whether candidate user a has a strictly worse (evictable)
// preemption key than incoming request b, matching SimPy's (priority, time, !preempt) ordering.
func preemptKeyGreater(a, b *Request) bool {
	if a.priority != b.priority {
		return a.priority > b.priority
	}
	if a.createdAt != b.createdAt {
		return a.createdAt > b.createdAt
	}
	// !preempt: false (0) < true (1), so non-preemptive user has larger key than preemptive requester.
	if a.preempt != b.preempt {
		return !a.preempt && b.preempt
	}
	return false
}

func (r *PreemptiveResource) triggerPut() {
	for len(r.queue) > 0 {
		req := r.queue[0]

		if len(r.users) >= r.capacity {
			if !req.preempt {
				return
			}
			// Find the most evictable active user (largest SimPy preemption key).
			victimIdx := -1
			for i, u := range r.users {
				if u.proc == req.proc && req.proc != nil {
					continue
				}
				if victimIdx == -1 || preemptKeyGreater(u, r.users[victimIdx]) {
					victimIdx = i
				}
			}
			if victimIdx == -1 || !preemptKeyGreater(r.users[victimIdx], req) {
				return
			}

			victim := r.users[victimIdx]
			copy(r.users[victimIdx:], r.users[victimIdx+1:])
			r.users[len(r.users)-1] = nil
			r.users = r.users[:len(r.users)-1]

			victim.granted = false
			victim.preempted = true
			r.emit(ResourcePreempted, victim, 0)

			if victim.proc != nil && victim.proc.IsAlive() {
				_ = victim.proc.Interrupt(&PreemptedError{
					By:         req.proc,
					UsageSince: victim.grantedAt,
					Resource:   r,
				})
			}
		}

		copy(r.queue, r.queue[1:])
		r.queue[len(r.queue)-1] = nil
		r.queue = r.queue[:len(r.queue)-1]

		r.users = append(r.users, req)
		req.granted = true
		req.grantedAt = r.env.now
		_ = req.baseEvent.succeed(PriorityNormal, 0)
		r.emit(ResourceGranted, req, req.grantedAt-req.createdAt)
	}
}

func (r *PreemptiveResource) release(req *Request) {
	if removeRequest(&r.users, req) {
		r.emit(ResourceReleased, req, 0)
		r.triggerPut()
		return
	}
	if removeRequest(&r.queue, req) {
		r.emit(ResourceCanceled, req, 0)
	}
}

func removeRequest(slice *[]*Request, target *Request) bool {
	s := *slice
	for i, r := range s {
		if r == target {
			copy(s[i:], s[i+1:])
			s[len(s)-1] = nil
			*slice = s[:len(s)-1]
			return true
		}
	}
	return false
}

func insertByPriority(queue *[]*Request, req *Request) {
	q := *queue
	idx := sort.Search(len(q), func(i int) bool {
		if q[i].priority != req.priority {
			return q[i].priority > req.priority
		}
		return q[i].seqID > req.seqID
	})
	q = append(q, nil)
	copy(q[idx+1:], q[idx:])
	q[idx] = req
	*queue = q
}
