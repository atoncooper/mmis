package main

import (
	"context"
	"fmt"
	"runtime"
	"runtime/debug"
	"sync"
	"time"
)

// M9 — Hard Memory Limit
//
// All algorithms run under a hard memory limit enforced via
// debug.SetMemoryLimit.  Go's runtime will increase GC frequency to stay
// within the limit; if GC cannot reclaim enough, the runtime panics with
// an out-of-memory fatal error — this is a hard limit, not advisory.
//
// The comparison reveals which algorithms stay within the limit and which
// GC-thrash or OOM.  MBR's memory-headroom expansion gate (θ_M = 0.80)
// should prevent expansion into scarce memory, giving it an advantage
// under tight limits.
//
// Usage:
//   go run . --metric=m9 --val-size=16384 --mem-limit=256

func runM9() {
	limitMB := int64(*memLimit)
	if limitMB == 0 {
		limitMB = 256 // default 256 MB
	}
	Banner(fmt.Sprintf("M9 — Hard Memory Limit (%d MB)", limitMB))

	limitBytes := limitMB * 1024 * 1024
	debug.SetMemoryLimit(limitBytes)
	defer debug.SetMemoryLimit(0)

	type result struct {
		Name            string  `json:"algorithm"`
		Repeats         int     `json:"repeats"`
		Ops             float64 `json:"ops"`
		OpsStd          float64 `json:"ops_std"`
		OpsCI95         float64 `json:"ops_ci95"`
		P50             float64 `json:"p50"`
		P99             float64 `json:"p99"`
		P99CI95         float64 `json:"p99_ci95"`
		PeakMem         float64 `json:"peak_mb"`
		PeakMemCI95     float64 `json:"peak_mb_ci95"`
		SysMem          float64 `json:"sys_mb"`
		GCRuns          float64 `json:"gc_runs_mean"`
		FinalSh         float64 `json:"final_shards_mean"`
		Survived        int     `json:"survived_runs"`
	}
	var results []result

	cfgs := []struct {
		name string
		f    func() (interface{ Run(context.Context, chan<- string) }, *algHarness)
	}{
		{staticNm(), func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(staticN()); return &staticAlg{h}, h
		}},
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
		{"MC(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newMCAlg(h), h
		}},
		{"CHM(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newCHMAlg(h), h
		}},
	}

	for _, cf := range cfgs {
		fmt.Printf("  %s:\n", cf.name)
		var opsVals, p50Vals, p99Vals, peakVals, sysVals, gcVals, finalVals []float64
		survivedRuns := 0
		for rep := 0; rep < *repeats; rep++ {
			alg, h := cf.f()
			decCh := make(chan string, 64)
			cleanup, _ := startAlgSafe(alg, decCh)
			go func() { for range decCh {} }()

			stop := make(chan struct{})
			var wg sync.WaitGroup
			runZipfLoad(h, *goroutines, stop, &wg)

			time.Sleep(3 * time.Second)
			runtime.GC()
			h.clearLat()
			tracker := StartResourceTracker(100 * time.Millisecond)
			prev := h.ops.Load()
			time.Sleep(10 * time.Second)
			ops := float64(h.ops.Load()-prev) / 10.0
			p50, p99, _, _ := h.latStats()
			tracker.Stop()
			peakMem, _, sysMem, gcRuns := tracker.Stats()

			close(stop)
			wg.Wait()
			cleanup.stopOnly(decCh)
			h.sample()

			opsVals = append(opsVals, ops)
			p50Vals = append(p50Vals, p50)
			p99Vals = append(p99Vals, p99)
			peakVals = append(peakVals, peakMem)
			sysVals = append(sysVals, sysMem)
			gcVals = append(gcVals, float64(gcRuns))
			finalVals = append(finalVals, float64(h.shards.Load()))
			survivedRuns++
			fmt.Printf("    rep %d/%d: ops=%.0f/s peak=%.1fMB gc=%d p99=%.0fus sh=%d\n",
				rep+1, *repeats, ops, peakMem, gcRuns, p99, h.shards.Load())
			h.stop()
		}
		opsMean, opsStd := meanStddev(opsVals)
		p50Mean, _ := meanStddev(p50Vals)
		p99Mean, p99Std := meanStddev(p99Vals)
		peakMean, peakStd := meanStddev(peakVals)
		sysMean, _ := meanStddev(sysVals)
		gcMean, _ := meanStddev(gcVals)
		finalMean, _ := meanStddev(finalVals)
		results = append(results, result{
			Name: cf.name, Repeats: survivedRuns,
			Ops: opsMean, OpsStd: opsStd, OpsCI95: ci95(opsStd, survivedRuns),
			P50: p50Mean, P99: p99Mean, P99CI95: ci95(p99Std, survivedRuns),
			PeakMem: peakMean, PeakMemCI95: ci95(peakStd, survivedRuns),
			SysMem: sysMean, GCRuns: gcMean, FinalSh: finalMean, Survived: survivedRuns,
		})
	}

	saveJSON("m9", results)
	fmt.Println()
	TblHdr(R("%-18s", "Algorithm"), R("%8s", "Ops/s"), R("%9s", "PeakMemMB"),
		R("%8s", "SysMB"), R("%4s", "GC"), R("%9s", "P99us"),
		R("%8s", "Shards"), R("%8s", "Verdict"))
	for _, r := range results {
		limitHWM := float64(limitMB)
		v := "OK"
		switch {
		case r.Survived == 0:
			v = "OOM ✗"
		case r.PeakMem > limitHWM:
			v = "over limit ✗"
		case r.PeakMem > limitHWM*0.9:
			v = "tight ⚠"
		default:
			v = "within limit ✓"
		}
		TblRow(R("%-18s", r.Name), R("%8.0f", r.Ops), R("%9.1f", r.PeakMem),
			R("%8.1f", r.SysMem), R("%4.0f", r.GCRuns), R("%9.0f", r.P99),
			R("%8.1f", r.FinalSh), v)
	}
	TblEnd(fmt.Sprintf("%d repeats in isolated runs; hard memory limit = %d MB.", *repeats, limitMB))

	fmt.Println("  Insight:")
	fmt.Println("  • debug.SetMemoryLimit is a HARD limit — Go panics if GC cannot satisfy it.")
	fmt.Println("  • Static(N) with too many shards wastes memory → may exceed limit first.")
	fmt.Println("  • LF/Naive may over-expand and hit the limit.")
	fmt.Println("  • MBR's memory-headroom gate (θ_M=0.80) prevents expansion when memory is tight.")
	fmt.Println("  • MRC-guided algorithms (SHARDS, Cuki) optimize for miss ratio under memory constraint.")
	fmt.Println()
}
