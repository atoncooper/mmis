package main

import (
	"runtime"
	"sync"
	"time"
)

// ResourceSample is a single memory/CPU snapshot.
type ResourceSample struct {
	Time     time.Time
	AllocMB  float64 // heap allocated (MB)
	SysMB    float64 // total OS memory (MB)
	NumGC    uint32  // cumulative GC count
}

// ResourceTracker runs a background goroutine that samples memory and CPU
// at fixed intervals during an experiment.  It records the full time-series
// and computes summary statistics.
type ResourceTracker struct {
	mu       sync.Mutex
	samples  []ResourceSample
	interval time.Duration
	stopCh   chan struct{}
	doneCh   chan struct{}
}

// StartResourceTracker creates and starts a tracker with the given interval.
func StartResourceTracker(interval time.Duration) *ResourceTracker {
	rt := &ResourceTracker{
		interval: interval,
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
	}
	go rt.loop()
	return rt
}

func (rt *ResourceTracker) loop() {
	defer close(rt.doneCh)
	ticker := time.NewTicker(rt.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			s := ResourceSample{
				Time:    time.Now(),
				AllocMB: float64(ms.Alloc) / (1024 * 1024),
				SysMB:   float64(ms.Sys) / (1024 * 1024),
				NumGC:   ms.NumGC,
			}
			rt.mu.Lock()
			rt.samples = append(rt.samples, s)
			rt.mu.Unlock()
		case <-rt.stopCh:
			return
		}
	}
}

// Stats returns (peak Alloc MB, mean Alloc MB, final Sys MB, total GC cycles).
func (rt *ResourceTracker) Stats() (peak, mean, sysMB float64, gcCount uint32) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if len(rt.samples) == 0 {
		return 0, 0, 0, 0
	}
	var sum float64
	for _, s := range rt.samples {
		if s.AllocMB > peak {
			peak = s.AllocMB
		}
		sum += s.AllocMB
	}
	mean = sum / float64(len(rt.samples))
	last := rt.samples[len(rt.samples)-1]
	sysMB = last.SysMB
	gcCount = last.NumGC
	return
}

// Peak returns the maximum Alloc MB observed.
func (rt *ResourceTracker) Peak() float64 {
	p, _, _, _ := rt.Stats()
	return p
}

// GC runs returns cumulative GC count.
func (rt *ResourceTracker) GCRuns() uint32 {
	_, _, _, gc := rt.Stats()
	return gc
}

// Count returns number of samples collected.
func (rt *ResourceTracker) Count() int {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return len(rt.samples)
}

// Stop halts the tracker and waits for the goroutine to exit.
func (rt *ResourceTracker) Stop() {
	close(rt.stopCh)
	<-rt.doneCh
}
