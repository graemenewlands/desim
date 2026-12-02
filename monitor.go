package desim

// ResourceStats collects time-weighted utilization, queue length, and wait time metrics
// for any Resource, PriorityResource, or PreemptiveResource via opt-in observer hooks.
type ResourceStats struct {
	env      *Environment
	capacity int

	startTime float64
	lastTime  float64
	lastCount int
	lastQueue int

	busyArea  float64
	queueArea float64

	maxCount int
	maxQueue int

	granted   int
	canceled  int
	preempted int
	totalWait float64
	maxWait   float64
}

// TrackResource attaches a ResourceStats collector to r starting from the current simulation time.
func TrackResource(r ObservableResource) *ResourceStats {
	env := r.Env()
	now := env.Now()
	s := &ResourceStats{
		env:       env,
		capacity:  r.Capacity(),
		startTime: now,
		lastTime:  now,
		lastCount: r.Count(),
		lastQueue: r.QueueLen(),
		maxCount:  r.Count(),
		maxQueue:  r.QueueLen(),
	}
	r.AddObserver(s.observe)
	return s
}

func (s *ResourceStats) observe(ev ResourceEvent) {
	dt := ev.Time - s.lastTime
	if dt > 0 {
		s.busyArea += float64(s.lastCount) * dt
		s.queueArea += float64(s.lastQueue) * dt
		s.lastTime = ev.Time
	}

	s.lastCount = ev.Count
	s.lastQueue = ev.QueueLen
	if ev.Count > s.maxCount {
		s.maxCount = ev.Count
	}
	if ev.QueueLen > s.maxQueue {
		s.maxQueue = ev.QueueLen
	}

	switch ev.Action {
	case ResourceGranted:
		s.granted++
		s.totalWait += ev.WaitTime
		if ev.WaitTime > s.maxWait {
			s.maxWait = ev.WaitTime
		}
	case ResourceCanceled:
		s.canceled++
	case ResourcePreempted:
		s.preempted++
	}
}

func (s *ResourceStats) areasNow() (busyArea, queueArea, elapsed float64) {
	now := s.env.Now()
	elapsed = now - s.startTime
	dt := now - s.lastTime
	busyArea = s.busyArea
	queueArea = s.queueArea
	if dt > 0 {
		busyArea += float64(s.lastCount) * dt
		queueArea += float64(s.lastQueue) * dt
	}
	return busyArea, queueArea, elapsed
}

// Utilization returns the time-weighted average fraction of capacity in use in [0, 1].
func (s *ResourceStats) Utilization() float64 {
	busy, _, elapsed := s.areasNow()
	if elapsed <= 0 || s.capacity <= 0 {
		return 0
	}
	return busy / (elapsed * float64(s.capacity))
}

// AvgCount returns the time-weighted average number of active users.
func (s *ResourceStats) AvgCount() float64 {
	busy, _, elapsed := s.areasNow()
	if elapsed <= 0 {
		return 0
	}
	return busy / elapsed
}

// AvgQueueLen returns the time-weighted average number of queued requests.
func (s *ResourceStats) AvgQueueLen() float64 {
	_, qArea, elapsed := s.areasNow()
	if elapsed <= 0 {
		return 0
	}
	return qArea / elapsed
}

// MaxCount returns the peak number of simultaneous active users observed.
func (s *ResourceStats) MaxCount() int { return s.maxCount }

// MaxQueueLen returns the peak queue length observed.
func (s *ResourceStats) MaxQueueLen() int { return s.maxQueue }

// Granted returns the total number of requests granted.
func (s *ResourceStats) Granted() int { return s.granted }

// Canceled returns the total number of queued requests canceled before grant (e.g. reneged).
func (s *ResourceStats) Canceled() int { return s.canceled }

// Preempted returns the total number of active requests evicted by higher-priority requests.
func (s *ResourceStats) Preempted() int { return s.preempted }

// AvgWait returns the mean wait time across all granted requests.
func (s *ResourceStats) AvgWait() float64 {
	if s.granted == 0 {
		return 0
	}
	return s.totalWait / float64(s.granted)
}

// MaxWait returns the maximum wait time observed for any granted request.
func (s *ResourceStats) MaxWait() float64 { return s.maxWait }

// ContainerStats collects time-weighted level statistics for a Container.
type ContainerStats struct {
	env       *Environment
	startTime float64
	lastTime  float64
	lastLevel float64
	levelArea float64

	minLevel float64
	maxLevel float64
	puts     int
	gets     int
	totalPut float64
	totalGet float64
}

// TrackContainer attaches a ContainerStats collector to c starting from the current simulation time.
func TrackContainer(c *Container) *ContainerStats {
	now := c.Env().Now()
	lvl := c.Level()
	s := &ContainerStats{
		env:       c.Env(),
		startTime: now,
		lastTime:  now,
		lastLevel: lvl,
		minLevel:  lvl,
		maxLevel:  lvl,
	}
	c.AddObserver(s.observe)
	return s
}

func (s *ContainerStats) observe(ev ContainerEvent) {
	dt := ev.Time - s.lastTime
	if dt > 0 {
		s.levelArea += s.lastLevel * dt
		s.lastTime = ev.Time
	}
	s.lastLevel = ev.Level
	if ev.Level < s.minLevel {
		s.minLevel = ev.Level
	}
	if ev.Level > s.maxLevel {
		s.maxLevel = ev.Level
	}
	switch ev.Action {
	case ContainerPutDone:
		s.puts++
		s.totalPut += ev.Amount
	case ContainerGetDone:
		s.gets++
		s.totalGet += ev.Amount
	}
}

// AvgLevel returns the time-weighted average level of the container.
func (s *ContainerStats) AvgLevel() float64 {
	now := s.env.Now()
	elapsed := now - s.startTime
	if elapsed <= 0 {
		return s.lastLevel
	}
	area := s.levelArea
	if dt := now - s.lastTime; dt > 0 {
		area += s.lastLevel * dt
	}
	return area / elapsed
}

func (s *ContainerStats) MinLevel() float64 { return s.minLevel }
func (s *ContainerStats) MaxLevel() float64 { return s.maxLevel }
func (s *ContainerStats) Puts() int         { return s.puts }
func (s *ContainerStats) Gets() int         { return s.gets }
func (s *ContainerStats) TotalPut() float64 { return s.totalPut }
func (s *ContainerStats) TotalGet() float64 { return s.totalGet }

// ObservableStore is implemented by Store[T], PriorityStore[T], and FilterStore[T].
type ObservableStore interface {
	Env() *Environment
	Len() int
	Capacity() int
	AddObserver(fn func(StoreEvent))
}

// StoreStats collects time-weighted item-count statistics for a Store, PriorityStore, or FilterStore.
type StoreStats struct {
	env       *Environment
	startTime float64
	lastTime  float64
	lastLen   int
	lenArea   float64
	maxLen    int
	puts      int
	gets      int
}

// TrackStore attaches a StoreStats collector to any Store[T], PriorityStore[T], or FilterStore[T].
func TrackStore(st ObservableStore) *StoreStats {
	now := st.Env().Now()
	n := st.Len()
	s := &StoreStats{
		env:       st.Env(),
		startTime: now,
		lastTime:  now,
		lastLen:   n,
		maxLen:    n,
	}
	st.AddObserver(s.observe)
	return s
}

func (s *StoreStats) observe(ev StoreEvent) {
	dt := ev.Time - s.lastTime
	if dt > 0 {
		s.lenArea += float64(s.lastLen) * dt
		s.lastTime = ev.Time
	}
	s.lastLen = ev.Len
	if ev.Len > s.maxLen {
		s.maxLen = ev.Len
	}
	switch ev.Action {
	case StorePutDone:
		s.puts++
	case StoreGetDone:
		s.gets++
	}
}

// AvgLen returns the time-weighted average number of items in the store.
func (s *StoreStats) AvgLen() float64 {
	now := s.env.Now()
	elapsed := now - s.startTime
	if elapsed <= 0 {
		return float64(s.lastLen)
	}
	area := s.lenArea
	if dt := now - s.lastTime; dt > 0 {
		area += float64(s.lastLen) * dt
	}
	return area / elapsed
}

func (s *StoreStats) MaxLen() int { return s.maxLen }
func (s *StoreStats) Puts() int   { return s.puts }
func (s *StoreStats) Gets() int   { return s.gets }
