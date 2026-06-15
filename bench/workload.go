package main

import (
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// WorkloadRunner runs a mixed GET/SET workload against a cache harness.
// Supports both Zipf (SET-only) and YCSB (mixed GET/SET) patterns.
type WorkloadRunner struct {
	h      *algHarness
	hit    atomic.Int64
	miss   atomic.Int64
	getOps atomic.Int64
	setOps atomic.Int64
}

// HitRate returns the cache hit rate since last reset.
func (w *WorkloadRunner) HitRate() float64 {
	h := w.hit.Load()
	m := w.miss.Load()
	total := h + m
	if total == 0 {
		return 0
	}
	return float64(h) / float64(total)
}

// GetOps returns GET operations count.
func (w *WorkloadRunner) GetOps() int64 { return w.getOps.Load() }

// SetOps returns SET operations count.
func (w *WorkloadRunner) SetOps() int64 { return w.setOps.Load() }

// ResetStats clears counters so measurements exclude preload and warmup.
func (w *WorkloadRunner) ResetStats() {
	w.hit.Store(0)
	w.miss.Store(0)
	w.getOps.Store(0)
	w.setOps.Store(0)
}

// Run starts a mixed workload against the cache.
// nGoroutines is the number of concurrent workers.
// workload type: "zipf" (SET-only), "ycsb-a" (50/50), "ycsb-b" (95/5),
// "ycsb-c" (100% read), "ycsb-d" (95/5 read/insert).
func (w *WorkloadRunner) Run(nGoroutines int, stop <-chan struct{}, wg *sync.WaitGroup) {
	// Pre-populate for YCSB workloads so reads make sense.
	if *workload != "zipf" {
		w.preload(20000)
	}

	for g := 0; g < nGoroutines; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(gid) + time.Now().UnixNano()))
			zf := rand.NewZipf(rng, zipfA, 1, uint64(keySpace-1))
			for {
				select {
				case <-stop:
					return
				default:
				}
				t0 := time.Now()
				w.doOp(rng, zf)
				w.h.recordLat(time.Since(t0).Nanoseconds())
				w.h.ops.Add(1)
			}
		}(g)
	}
}

// RunWithReaders starts a workload with separate reader and writer goroutines.
// Used for YCSB workloads that have explicit read/write ratios.
func (w *WorkloadRunner) RunWithReaders(nReaders, nWriters int, stop <-chan struct{}, wg *sync.WaitGroup) {
	// Pre-populate for YCSB workloads.
	if *workload != "zipf" {
		w.preload(20000)
	}

	// Reader goroutines
	for g := 0; g < nReaders; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(gid) + time.Now().UnixNano()))
			zf := rand.NewZipf(rng, zipfA, 1, uint64(keySpace-1))
			for {
				select {
				case <-stop:
					return
				default:
				}
				t0 := time.Now()
				key := genKey(int(zf.Uint64()))
				_, err := w.h.cache.Get(key)
				if err == nil {
					w.hit.Add(1)
				} else {
					w.miss.Add(1)
				}
				w.h.recordLat(time.Since(t0).Nanoseconds())
				w.h.ops.Add(1)
				w.getOps.Add(1)
			}
		}(g)
	}

	// Writer goroutines
	for g := 0; g < nWriters; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(gid+nReaders) + time.Now().UnixNano()))
			zf := rand.NewZipf(rng, zipfA, 1, uint64(keySpace-1))
			for {
				select {
				case <-stop:
					return
				default:
				}
				t0 := time.Now()
				w.h.cache.Set(genKey(int(zf.Uint64())), genVal(rng), 0)
				w.h.recordLat(time.Since(t0).Nanoseconds())
				w.h.ops.Add(1)
				w.setOps.Add(1)
			}
		}(g)
	}
}

// doOp handles a single operation for the Zipf (SET-only) workload.
func (w *WorkloadRunner) doOp(rng *rand.Rand, zf *rand.Zipf) {
	switch *workload {
	case "ycsb-a":
		// 50% read, 50% write
		if rng.Intn(2) == 0 {
			key := genKey(int(zf.Uint64()))
			_, err := w.h.cache.Get(key)
			if err == nil {
				w.hit.Add(1)
			} else {
				w.miss.Add(1)
			}
			w.getOps.Add(1)
		} else {
			w.h.cache.Set(genKey(int(zf.Uint64())), genVal(rng), 0)
			w.setOps.Add(1)
		}
	case "ycsb-b":
		// 95% read, 5% write
		if rng.Intn(20) < 19 {
			key := genKey(int(zf.Uint64()))
			_, err := w.h.cache.Get(key)
			if err == nil {
				w.hit.Add(1)
			} else {
				w.miss.Add(1)
			}
			w.getOps.Add(1)
		} else {
			w.h.cache.Set(genKey(int(zf.Uint64())), genVal(rng), 0)
			w.setOps.Add(1)
		}
	case "ycsb-c":
		// 100% read
		key := genKey(int(zf.Uint64()))
		_, err := w.h.cache.Get(key)
		if err == nil {
			w.hit.Add(1)
		} else {
			w.miss.Add(1)
		}
		w.getOps.Add(1)
	case "ycsb-d":
		// 95% read, 5% insert (new keys — use a different key space)
		if rng.Intn(20) < 19 {
			key := genKey(int(zf.Uint64()))
			_, err := w.h.cache.Get(key)
			if err == nil {
				w.hit.Add(1)
			} else {
				w.miss.Add(1)
			}
			w.getOps.Add(1)
		} else {
			// Insert new key from outside the main key space
			newKey := genKey(keySpace + rng.Intn(keySpace))
			w.h.cache.Set(newKey, genVal(rng), 0)
			w.setOps.Add(1)
		}
	default: // zipf — track key reuse (Get before Set for hit rate)
		key := genKey(int(zf.Uint64()))
		_, err := w.h.cache.Get(key)
		if err == nil {
			w.hit.Add(1)
		} else {
			w.miss.Add(1)
		}
		w.h.cache.Set(key, genVal(rng), 0)
		w.setOps.Add(1)
	}
}

// preload fills the cache with initial data so YCSB read operations have keys to hit.
func (w *WorkloadRunner) preload(n int) {
	rng := rand.New(rand.NewSource(42))
	zf := rand.NewZipf(rng, zipfA, 1, uint64(keySpace-1))
	for i := 0; i < n; i++ {
		key := genKey(int(zf.Uint64()))
		val := genVal(rng)
		w.h.cache.Set(key, val, 0)
	}
}
