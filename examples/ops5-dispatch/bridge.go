package main

import (
	"fmt"
	"strings"
	"time"

	"github.com/graemenewlands/desim"
	"github.com/graemenewlands/ops5/pkg/engine"
	"github.com/graemenewlands/ops5/pkg/model"
)

// Bridge connects a deterministic desim.Environment with an ops5.TimeAwareEngine:
//   - Synchronizes ops5's clock directly to desim.Environment.Now().
//   - Mirrors desim Resource and Container snapshots into ops5 Working Memory.
//   - Dispatches ops5 command WMEs back into desim processes/events via wm.Listener.
//   - Allows desim processes to assert facts and await strongly-typed rule conclusions
//     via desim.ValueEvent[T].
type Bridge struct {
	Env      *desim.Environment
	Engine   *engine.TimeAwareEngine
	Epoch    time.Time
	TimeUnit time.Duration

	commands map[string][]func(*model.WME)
	waiters  map[waitKey]func(*model.WME)

	// Tracks mirrored singleton WME timetags so we update them cleanly on state changes.
	mirrorTags map[string]int64
}

type waitKey struct {
	class string
	attr  string
	val   string
}

// NewBridge creates a synchronized Bridge between env and tae.
// One simulation time unit equals unit (e.g. time.Minute) starting from epoch.
func NewBridge(env *desim.Environment, tae *engine.TimeAwareEngine, epoch time.Time, unit time.Duration) *Bridge {
	b := &Bridge{
		Env:        env,
		Engine:     tae,
		Epoch:      epoch,
		TimeUnit:   unit,
		commands:   make(map[string][]func(*model.WME)),
		waiters:    make(map[waitKey]func(*model.WME)),
		mirrorTags: make(map[string]int64),
	}

	// 1. Bind ops5 virtual clock directly to desim's deterministic clock.
	tae.SetClock(func() time.Time {
		return epoch.Add(time.Duration(env.Now() * float64(unit)))
	})

	// 2. Listen to Working Memory assertions to trigger commands & wake awaiting processes.
	tae.WorkingMemory().AddListener(b)
	return b
}

// OnAssert implements wm.Listener.
func (b *Bridge) OnAssert(wme *model.WME) {
	cls := strings.ToLower(wme.Class)

	// Wake any desim process awaiting a specific (class, attr, value) WME.
	for k, fn := range b.waiters {
		if k.class != cls {
			continue
		}
		if v, ok := wme.Get(k.attr); ok && fmt.Sprint(v.Raw()) == k.val {
			delete(b.waiters, k)
			fn(wme)
		}
	}

	// Dispatch general command handlers registered for this WME class.
	for _, fn := range b.commands[cls] {
		fn(wme)
	}
}

// OnRetract implements wm.Listener.
func (b *Bridge) OnRetract(*model.WME) {}

// OnCommand registers a callback invoked whenever an OPS5 rule asserts a WME of class.
func (b *Bridge) OnCommand(class string, fn func(*model.WME)) {
	cls := strings.ToLower(class)
	b.commands[cls] = append(b.commands[cls], fn)
}

// MirrorResource keeps a singleton WME of class (e.g. "tech-pool") synchronized
// with r's live Count, Capacity, and QueueLen via desim's opt-in observer hook.
func (b *Bridge) MirrorResource(r desim.ObservableResource, class string) {
	cls := strings.ToLower(class)
	b.Engine.DeclareClass(cls, []string{"busy", "capacity", "queued"})

	syncState := func(count, capacity, queued int) {
		b.upsertSingleton(cls, map[string]model.Value{
			"busy":     model.NewInt(int64(count)),
			"capacity": model.NewInt(int64(capacity)),
			"queued":   model.NewInt(int64(queued)),
		})
	}

	syncState(r.Count(), r.Capacity(), r.QueueLen())
	r.AddObserver(func(ev desim.ResourceEvent) {
		syncState(ev.Count, ev.Capacity, ev.QueueLen)
	})
}

// MirrorContainer keeps a singleton WME of class (e.g. "inventory") synchronized
// with c's live Level and Capacity, and quiesces OPS5 whenever the level changes
// so inventory-threshold rules (like automatic reorders) react immediately.
func (b *Bridge) MirrorContainer(c *desim.Container, class string, extraAttrs func() map[string]model.Value) {
	cls := strings.ToLower(class)
	b.Engine.DeclareClass(cls, []string{"level", "capacity", "restocking"})

	syncState := func(level, capacity float64, runRules bool) {
		attrs := map[string]model.Value{
			"level":    model.NewFloat(level),
			"capacity": model.NewFloat(capacity),
		}
		if extraAttrs != nil {
			for k, v := range extraAttrs() {
				attrs[k] = v
			}
		}
		b.upsertSingleton(cls, attrs)
		if runRules {
			_, _ = b.Engine.Run(0)
		}
	}

	syncState(c.Level(), c.Capacity(), false)
	c.AddObserver(func(ev desim.ContainerEvent) {
		syncState(ev.Level, ev.Capacity, true)
	})
}

func (b *Bridge) upsertSingleton(class string, attrs map[string]model.Value) {
	if tag, ok := b.mirrorTags[class]; ok {
		if wme, err := b.Engine.Modify(tag, attrs); err == nil {
			b.mirrorTags[class] = wme.Timetag
			return
		}
	}
	wme := b.Engine.Make(class, attrs)
	b.mirrorTags[class] = wme.Timetag
}

// AwaitDecision asserts requestFact into OPS5, quiesces the rule engine at the
// current simulation timestamp, and blocks process p until OPS5 asserts a matching
// WME of decisionClass where matchAttr == matchVal, unmarshaling it into T.
func AwaitDecision[T any](
	b *Bridge,
	p *desim.Process,
	requestFact any,
	decisionClass string,
	matchAttr string,
	matchVal any,
) (T, error) {
	var zero T
	ev := desim.NewValueEvent[T](b.Env)
	key := waitKey{
		class: strings.ToLower(decisionClass),
		attr:  strings.ToLower(matchAttr),
		val:   fmt.Sprint(matchVal),
	}

	b.waiters[key] = func(wme *model.WME) {
		var out T
		if err := model.UnmarshalWME(wme, &out); err != nil {
			_ = ev.Fail(err)
			return
		}
		_ = ev.Succeed(out)
	}

	if _, err := b.Engine.MakeFromStruct(requestFact); err != nil {
		delete(b.waiters, key)
		return zero, err
	}
	if _, err := b.Engine.Run(0); err != nil {
		delete(b.waiters, key)
		return zero, err
	}

	return ev.Await(p)
}
