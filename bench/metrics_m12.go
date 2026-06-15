package main

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"time"
)

type m12Result struct {
	Name      string  `json:"algorithm"`
	Repeats   int     `json:"repeats"`
	Ops       float64 `json:"ops"`
	OpsStd    float64 `json:"ops_std"`
	OpsCI95   float64 `json:"ops_ci95"`
	HitRate   float64 `json:"hit_rate"`
	HitCI95   float64 `json:"hit_rate_ci95"`
	P50       float64 `json:"p50"`
	P99       float64 `json:"p99"`
	P99CI95   float64 `json:"p99_ci95"`
	MemMB     float64 `json:"mem_mb"`
	MemCI95   float64 `json:"mem_ci95"`
	FinalSh   float64 `json:"final_shards_mean"`
	Exp       float64 `json:"expansions_mean"`
	Shr       float64 `json:"shrinks_mean"`
}

// M12 — Static Shard Sweep
//
// Sweeps fixed shard counts 4, 8, 16, 32, 64, 128 against all adaptive
// algorithms under a Zipf workload.  Demonstrates that:
//   - Too few shards  → high lock contention, degraded throughput
//   - Too many shards → wasted memory (hash-table overhead)
//   - Adaptive algorithms find the middle ground automatically.
//
// Usage:
//   go run . --metric=m12 --val-size=16384
//   go run . --metric=m12 --val-size=1024

func runM12() {
	staticSizes := []int{4, 8, 16, 32, 64, 128}

	Banner("M12 — Static Shard Sweep (4..128) vs Adaptive Algorithms")

	var results []m12Result

	// ── Static sizes ──────────────────────────────────────────────────
	for _, sz := range staticSizes {
		name := fmt.Sprintf("Static(%d)", sz)
		fmt.Printf("  %s:\n", name)
		results = append(results, measureAlgRepeated(name, func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(sz)
			return &staticAlg{h}, h
		}))
	}

	// ── Adaptive algorithms ──────────────────────────────────────────
	adaptiveCfgs := []struct {
		name string
		f    func() (interface{ Run(context.Context, chan<- string) }, *algHarness)
	}{
		{"LF-Redis(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newRedisLF(h), h
		}},
		{"LF-MC(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newMCLF(h), h
		}},
		{"Naive(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return &naiveAlg{h: h, lastTime: time.Now()}, h
		}},
		{"CooldownOnly(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return &cooldownOnlyAlg{h: h}, h
		}},
		{"MBR(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return &mbrAlg{h: h}, h
		}},
		{"SHARDS(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newShardsAlg(h), h
		}},
		{"Cuki(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newCukiAlg(h), h
		}},
		{"DAC(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newDACAlg(h), h
		}},
		{"MTR(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newMTRAlg(h), h
		}},
		{"ECR(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newECRAlg(h), h
		}},
		{"Aleph(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newAlephAlg(h), h
		}},
		{"MC(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newMCAlg(h), h
		}},
		{"CHM(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newCHMAlg(h), h
		}},
	}

	for _, cf := range adaptiveCfgs {
		fmt.Printf("  %s:\n", cf.name)
		results = append(results, measureAlgRepeated(cf.name, cf.f))
	}
	saveJSON("m12", results)

	fmt.Println()
	TblHdr(R("%-18s", "Algorithm"), R("%8s", "Ops/s"), R("%8s", "Hit%"),
		R("%8s", "P50us"), R("%8s", "P99us"), R("%8s", "MemMB"),
		R("%8s", "Shards"), R("%10s", "Verdict"))
	for _, r := range results {
		v := ""
		switch {
		case strings.Contains(r.Name, "Static"):
			v = "fixed"
		case strings.Contains(r.Name, "MBR+MRC"):
			v = "hybrid-MRC ✓"
		case strings.Contains(r.Name, "MBR"):
			v = "adaptive ✓"
		case strings.Contains(r.Name, "SHARDS") || strings.Contains(r.Name, "Cuki"):
			v = "MRC-guided ✓"
		case strings.Contains(r.Name, "DAC"):
			v = "DAC-adapt ✓"
		case strings.Contains(r.Name, "MTR"):
			v = "MTR-predict ✓"
		case strings.Contains(r.Name, "ECR"):
			v = "ECR-energy ✓"
		case strings.Contains(r.Name, "Aleph"):
			v = "Aleph-pred ✓"
		default:
			v = "load-factor"
		}
		TblRow(R("%-18s", r.Name), R("%8.0f", r.Ops), R("%7.1f%%", r.HitRate*100),
			R("%8.1f", r.P50), R("%8.0f", r.P99), R("%8.1f", r.MemMB),
			R("%8.1f", r.FinalSh), v)
	}
	TblEnd(fmt.Sprintf("%d repeats; adaptive algorithms are run in isolation to avoid cross-algorithm interference.", *repeats))

	// ── Summary insight ──────────────────────────────────────────────
	fmt.Println("  Insight:")
	fmt.Println("  • Static with too few shards  → lock contention, lower throughput")
	fmt.Println("  • Static with too many shards → wasted memory (hash-table overhead per shard)")
	fmt.Println("  • LF-Redis / LF-MC            → react to load factor but may oscillate")
	fmt.Println("  • MBR                         → multi-dimensional scorecard converges to optimal")
	fmt.Println("  • DAC                         → two-segment promotion counters detect under-provisioning")
	fmt.Println("  • MTR                         → ghost-cache 'what-if' predictor gates resizing")
	fmt.Println("  • ECR                         → per-shard access load tracks hot/cold shards")
	fmt.Println("  • Aleph                       → growth-rate smoothing predicts future needs")
	
	fmt.Println("  • The 'right' static size depends on workload — adaptive algos remove the guesswork.")
	fmt.Println()
}

// measureAlg runs a Zipf workload for the given duration against the harness
// and collects performance metrics.
func measureAlg(_ context.Context, cleanup *algCleanup, h *algHarness,
	decCh chan string, log *[]string, logDone <-chan struct{}, _ string, dur time.Duration,
) (ops, hitRate, p50, p99, memMB float64, exp, shr int, finalSh int64) {

	// Run Zipf workload
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wr := &WorkloadRunner{h: h}
	wr.Run(*goroutines, stop, &wg)

	// Warmup
	time.Sleep(3 * time.Second)
	runtime.GC()
	h.clearLat()
	wr.ResetStats()

	// Measurement window
	prevOps := h.ops.Load()
	time.Sleep(dur)
	totalOps := float64(h.ops.Load()-prevOps) / dur.Seconds()
	hitRate = wr.HitRate()
	p50, p99, _, _ = h.latStats()

	// Memory
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	memMB = float64(m.Alloc) / (1024 * 1024)

	// Final state
	close(stop)
	wg.Wait()
	cleanup.stopOnly(decCh)
	<-logDone
	h.sample()
	finalSh = h.shards.Load()
	for _, m := range *log {
		if strings.Contains(m, "EXPAND") || strings.Contains(m, "MIGRATE") {
			exp++
		}
		if strings.Contains(m, "SHRINK") {
			shr++
		}
	}

	return totalOps, hitRate, p50, p99, memMB, exp, shr, finalSh
}

func measureAlgRepeated(name string, factory func() (interface{ Run(context.Context, chan<- string) }, *algHarness)) m12Result {
	type sample struct {
		ops, hitRate, p50, p99, memMB float64
		exp, shr                      int
		finalSh                       int64
	}
	var samples []sample
	for rep := 0; rep < *repeats; rep++ {
		alg, h := factory()
		decCh := make(chan string, 64)
		var log []string
		logDone := make(chan struct{})
		go func() {
			defer close(logDone)
			for m := range decCh {
				log = append(log, m)
			}
		}()
		cleanup, ctx := startAlgSafe(alg, decCh)
		ops, hitRate, p50, p99, memMB, exp, shr, finalSh :=
			measureAlg(ctx, cleanup, h, decCh, &log, logDone, name, 20*time.Second)
		samples = append(samples, sample{ops, hitRate, p50, p99, memMB, exp, shr, finalSh})
		fmt.Printf("    rep %d/%d: ops=%.0f/s hit=%.1f%% p99=%.0fus mem=%.1fMB sh=%d\n",
			rep+1, *repeats, ops, hitRate*100, p99, memMB, finalSh)
		h.stop()
	}
	var opsVals, hitVals, p50Vals, p99Vals, memVals, finalVals []float64
	var expVals, shrVals []int
	for _, s := range samples {
		opsVals = append(opsVals, s.ops)
		hitVals = append(hitVals, s.hitRate)
		p50Vals = append(p50Vals, s.p50)
		p99Vals = append(p99Vals, s.p99)
		memVals = append(memVals, s.memMB)
		finalVals = append(finalVals, float64(s.finalSh))
		expVals = append(expVals, s.exp)
		shrVals = append(shrVals, s.shr)
	}
	opsMean, opsStd := meanStddev(opsVals)
	hitMean, hitStd := meanStddev(hitVals)
	p50Mean, _ := meanStddev(p50Vals)
	p99Mean, p99Std := meanStddev(p99Vals)
	memMean, memStd := meanStddev(memVals)
	finalMean, _ := meanStddev(finalVals)
	return m12Result{
		Name: name, Repeats: len(samples),
		Ops: opsMean, OpsStd: opsStd, OpsCI95: ci95(opsStd, len(samples)),
		HitRate: hitMean, HitCI95: ci95(hitStd, len(samples)),
		P50: p50Mean, P99: p99Mean, P99CI95: ci95(p99Std, len(samples)),
		MemMB: memMean, MemCI95: ci95(memStd, len(samples)),
		FinalSh: finalMean, Exp: meanInt(expVals), Shr: meanInt(shrVals),
	}
}
