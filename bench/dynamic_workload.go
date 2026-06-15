package main

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// Phase defines one segment of a dynamic workload.
type Phase struct {
	Name       string
	Duration   time.Duration
	Goroutines int
	ReadRatio  float64 // 0 = write-only, 1 = read-only
	InsertNew  bool    // insert keys from beyond keySpace
}

// DefaultDynamicPhases returns a preset burst→steady→cooldown cycle.
func DefaultDynamicPhases() []Phase {
	return []Phase{
		{Name: "WARMUP", Duration: 30 * time.Second, Goroutines: *steadyGoroutines, ReadRatio: 0, InsertNew: false},
		{Name: "BURST", Duration: *burstDuration, Goroutines: *burstGoroutines, ReadRatio: 0.3, InsertNew: true},
		{Name: "STEADY", Duration: *steadyDuration, Goroutines: *steadyGoroutines, ReadRatio: 0.5, InsertNew: false},
		{Name: "COOLDOWN", Duration: 30 * time.Second, Goroutines: *steadyGoroutines / 2, ReadRatio: 1.0, InsertNew: false},
	}
}

// DynamicWorkload runs phased workloads against a harness, cycling through
// phases until the context is cancelled.
type DynamicWorkload struct {
	h        *algHarness
	phases   []Phase
	hit      atomic.Int64
	miss     atomic.Int64
	getOps   atomic.Int64
	setOps   atomic.Int64
	curPhase atomic.Value // string, current phase name
}

// NewDynamicWorkload creates a dynamic workload runner.
func NewDynamicWorkload(h *algHarness, phases []Phase) *DynamicWorkload {
	dw := &DynamicWorkload{h: h, phases: phases}
	dw.curPhase.Store("INIT")
	return dw
}

// CurrentPhase returns the name of the currently active phase.
func (dw *DynamicWorkload) CurrentPhase() string {
	v := dw.curPhase.Load()
	if v == nil {
		return "INIT"
	}
	return v.(string)
}

// HitRate returns the cache hit rate since last reset.
func (dw *DynamicWorkload) HitRate() float64 {
	h := dw.hit.Load()
	m := dw.miss.Load()
	total := h + m
	if total == 0 {
		return 0
	}
	return float64(h) / float64(total)
}

// ResetStats clears counters.
func (dw *DynamicWorkload) ResetStats() {
	dw.hit.Store(0)
	dw.miss.Store(0)
	dw.getOps.Store(0)
	dw.setOps.Store(0)
}

// Run starts the phased workload. Each phase runs a set of goroutines that stop
// when the phase ends; new goroutines are launched for the next phase.
// Phases cycle until ctx is cancelled.
func (dw *DynamicWorkload) Run(ctx context.Context) {
	ks := effectiveKeySpace()
	phaseIdx := 0

	for ctx.Err() == nil {
		ph := dw.phases[phaseIdx%len(dw.phases)]
		dw.curPhase.Store(ph.Name)
		phaseIdx++

		if dw.h.mon != nil {
			fmt.Printf("  [phase] %s  goroutines=%d  duration=%v  readRatio=%.0f%%  insertNew=%v\n",
				ph.Name, ph.Goroutines, ph.Duration, ph.ReadRatio*100, ph.InsertNew)
		}

		var wg sync.WaitGroup
		stop := make(chan struct{})
		deadline := time.After(ph.Duration)

		for g := 0; g < ph.Goroutines; g++ {
			wg.Add(1)
			go dw.worker(g, ph, ks, stop, &wg)
		}

		// Wait for phase duration, then signal workers to stop.
		select {
		case <-deadline:
			close(stop)
		case <-ctx.Done():
			close(stop)
		}
		wg.Wait()
	}
}

func (dw *DynamicWorkload) worker(gid int, ph Phase, ks int, stop <-chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()
	rng := rand.New(rand.NewSource(int64(gid) + time.Now().UnixNano()))
	zf := rand.NewZipf(rng, zipfA, 1, uint64(ks-1))

	for {
		select {
		case <-stop:
			return
		default:
		}
		t0 := time.Now()
		dw.doOp(rng, zf, ph, ks)
		dw.h.recordLat(time.Since(t0).Nanoseconds())
		dw.h.ops.Add(1)
	}
}

func (dw *DynamicWorkload) doOp(rng *rand.Rand, zf *rand.Zipf, ph Phase, ks int) {
	if ph.ReadRatio >= 1.0 {
		// Read-only
		key := genKey(int(zf.Uint64()))
		_, err := dw.h.cache.Get(key)
		if err == nil {
			dw.hit.Add(1)
		} else {
			dw.miss.Add(1)
		}
		dw.getOps.Add(1)
		return
	}

	roll := rng.Float64()
	if roll < ph.ReadRatio {
		// Read
		key := genKey(int(zf.Uint64()))
		_, err := dw.h.cache.Get(key)
		if err == nil {
			dw.hit.Add(1)
		} else {
			dw.miss.Add(1)
		}
		dw.getOps.Add(1)
	} else {
		// Write
		keyNum := int(zf.Uint64())
		if ph.InsertNew {
			keyNum = ks + rng.Intn(ks)
		}
		key := genKey(keyNum)
		val := genVal(rng)
		dw.h.cache.Set(key, val, 0)
		dw.setOps.Add(1)
	}
}
