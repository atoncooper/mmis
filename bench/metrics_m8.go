// M8: Standard YCSB Workload Benchmark (A–F)
// =============================================
//
// Runs all six standard YCSB workloads (A–F) in-process against each algorithm,
// following the official YCSB specification (Cooper et al., SOCC 2010).
//
// This uses proper LOAD+RUN phases, field-based data model, userXXXX key naming,
// and standard Zipfian/Uniform/Latest distributions — equivalent to running the
// official YCSB benchmark but with the cache accessed directly in-process to
// isolate the shard-count adaptation policy.

package main

import (
	"context"
	"fmt"
	"strings"
	"time"
)

func runM8() {
	// Dynamic phased workload mode (--dynamic).
	if *dynamicMode {
		runM8Dynamic()
		return
	}

	cfg := DefaultYCSBConfig()
	cfg.FieldLength = int64(*valSize / 10)
	if cfg.FieldLength < 10 {
		cfg.FieldLength = 10
	}
	cfg.RecordCount = 500000

	var workloads []YCSBWorkloadSpec
	switch *workload {
	case "ycsb-a", "workloada", "a":
		workloads = []YCSBWorkloadSpec{YCSBWorkloadA}
	case "ycsb-b", "workloadb", "b":
		workloads = []YCSBWorkloadSpec{YCSBWorkloadB}
	case "ycsb-c", "workloadc", "c":
		workloads = []YCSBWorkloadSpec{YCSBWorkloadC}
	case "ycsb-d", "workloadd", "d":
		workloads = []YCSBWorkloadSpec{YCSBWorkloadD}
	case "ycsb-e", "workloade", "e":
		workloads = []YCSBWorkloadSpec{YCSBWorkloadE}
	case "ycsb-f", "workloadf", "f":
		workloads = []YCSBWorkloadSpec{YCSBWorkloadF}
	default:
		workloads = []YCSBWorkloadSpec{
			YCSBWorkloadA, YCSBWorkloadB, YCSBWorkloadC,
			YCSBWorkloadD, YCSBWorkloadE, YCSBWorkloadF,
		}
	}

	Banner(fmt.Sprintf("M8 — Standard YCSB Workloads (A–F) | fieldLen=%dB records=%d",
		cfg.FieldLength, cfg.RecordCount))

	type algFactory struct {
		name string
		f    func() (interface{ Run(context.Context, chan<- string) }, *algHarness)
	}

	cfgs := []algFactory{
		{staticNm(), func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(staticN())
			return &staticAlg{h}, h
		}},
		{"LF-Redis(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4)
			return newRedisLF(h), h
		}},
		{"LF-MC(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4)
			return newMCLF(h), h
		}},
		{"Naive(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4)
			return &naiveAlg{h: h, lastTime: time.Now()}, h
		}},
		{"CooldownOnly(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return &cooldownOnlyAlg{h: h}, h
		}},
		{"MBR(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4)
			return &mbrAlg{h: h}, h
		}},
		{"SHARDS(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4)
			return newShardsAlg(h), h
		}},
		{"Cuki(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4)
			return newCukiAlg(h), h
		}},
		{"DAC(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4)
			return newDACAlg(h), h
		}},
		{"MTR(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4)
			return newMTRAlg(h), h
		}},
		{"ECR(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4)
			return newECRAlg(h), h
		}},
		{"Aleph(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4)
			return newAlephAlg(h), h
		}},
		{"MC(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4)
			return newMCAlg(h), h
		}},
		{"CHM(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4)
			return newCHMAlg(h), h
		}},
	}

	type sample struct {
		Ops     float64
		HitRate float64
		P50     float64
		P99     float64
		FinalSh int64
		Exp     int
		Shr     int
	}
	type row struct {
		Name       string  `json:"algorithm"`
		Workload   string  `json:"workload"`
		Ops        float64 `json:"ops"`
		OpsStd     float64 `json:"ops_std"`
		HitRate    float64 `json:"hit_rate"`
		HitStd     float64 `json:"hit_rate_std"`
		P50        float64 `json:"p50"`
		P50Std     float64 `json:"p50_std"`
		P99        float64 `json:"p99"`
		P99Std     float64 `json:"p99_std"`
		FinalSh    float64 `json:"final_shards_mean"`
		FinalShStd float64 `json:"final_shards_std"`
		Exp        float64 `json:"expansions_mean"`
		Shr        float64 `json:"shrinks_mean"`
		Repeats    int     `json:"repeats"`
	}

	var allRows []row

	for _, wl := range workloads {
		fmt.Printf("\n  === YCSB %s (%s, scanLen=%d) ===\n\n",
			strings.ToUpper(wl.Name), wl.RequestDist, wl.ScanLength)

		wlRows := []row{}
		for _, cf := range cfgs {
			fmt.Printf("  %s:\n", cf.name)
			var samples []sample

			for rep := 0; rep < *repeats; rep++ {
				alg, h := cf.f()
				decCh := make(chan string, 64)

				var log []string
				logDone := make(chan struct{})
				go func() {
					defer close(logDone)
					for m := range decCh {
						log = append(log, m)
					}
				}()

				cleanup, _ := startAlgSafe(alg, decCh)

				wlCfg := cfg
				wlCfg.ScanLength = wl.ScanLength
				if wl.InsertStart > 0 {
					wlCfg.InsertStart = wl.InsertStart
				}

				result := RunStandardYCSB(h, wl, wlCfg, 10)

				exp, shr := 0, 0
				for _, m := range log {
					if strings.Contains(m, "EXPAND") || strings.Contains(m, "MIGRATE") {
						exp++
					}
					if strings.Contains(m, "SHRINK") {
						shr++
					}
				}

				cleanup.stopOnly(decCh)
				<-logDone
				h.sample()
				finalSh := h.shards.Load()

				samples = append(samples, sample{
					Ops: result.OpsPerSec, HitRate: result.HitRate,
					P50: result.P50, P99: result.P99, FinalSh: finalSh,
					Exp: exp, Shr: shr,
				})

				fmt.Printf("    rep %d/%d: ops=%.0f/s hitRate=%.1f%% p99=%.0fus finalSh=%d exp=%d shr=%d\n",
					rep+1, *repeats, result.OpsPerSec, result.HitRate*100, result.P99, finalSh, exp, shr)
				h.stop()
			}

			var opsVals, hitVals, p50Vals, p99Vals, finalVals, expVals, shrVals []float64
			for _, s := range samples {
				opsVals = append(opsVals, s.Ops)
				hitVals = append(hitVals, s.HitRate)
				p50Vals = append(p50Vals, s.P50)
				p99Vals = append(p99Vals, s.P99)
				finalVals = append(finalVals, float64(s.FinalSh))
				expVals = append(expVals, float64(s.Exp))
				shrVals = append(shrVals, float64(s.Shr))
			}
			opsMean, opsStd := meanStddev(opsVals)
			hitMean, hitStd := meanStddev(hitVals)
			p50Mean, p50Std := meanStddev(p50Vals)
			p99Mean, p99Std := meanStddev(p99Vals)
			finalMean, finalStd := meanStddev(finalVals)
			expMean, _ := meanStddev(expVals)
			shrMean, _ := meanStddev(shrVals)

			r := row{
				Name: cf.name, Workload: wl.Name, Repeats: len(samples),
				Ops: opsMean, OpsStd: opsStd,
				HitRate: hitMean, HitStd: hitStd,
				P50: p50Mean, P50Std: p50Std,
				P99: p99Mean, P99Std: p99Std,
				FinalSh: finalMean, FinalShStd: finalStd,
				Exp: expMean, Shr: shrMean,
			}
			wlRows = append(wlRows, r)
			allRows = append(allRows, r)

			fmt.Printf("    summary: ops=%s/s hitRate=%s%% p99=%s us finalSh=%.1f exp=%.1f shr=%.1f\n",
				fmtMeanCI(opsMean, ci95(opsStd, len(samples)), 0),
				fmtMeanCI(hitMean*100, ci95(hitStd, len(samples))*100, 1),
				fmtMeanCI(p99Mean, ci95(p99Std, len(samples)), 0),
				finalMean, expMean, shrMean)
		}

		fmt.Println()
		fmt.Println("  ────────────────────────────────────────────────────────────────────────────────")
		fmt.Printf("  %-14s │ %12s │ %10s │ %10s │ %8s │ %5s │ %5s\n",
			"Algorithm", "Ops/s", "HitRate%", "P99(us)", "FinalSh", "Exp", "Shr")
		fmt.Println("  ────────────────────────────────────────────────────────────────────────────────")
		for _, rr := range wlRows {
			fmt.Printf("  %-14s │ %12s │ %10s │ %10s │ %8.1f │ %5.1f │ %5.1f\n",
				rr.Name,
				fmtMeanCI(rr.Ops, ci95(rr.OpsStd, rr.Repeats), 0),
				fmtMeanCI(rr.HitRate*100, ci95(rr.HitStd, rr.Repeats)*100, 1)+"%",
				fmtMeanCI(rr.P99, ci95(rr.P99Std, rr.Repeats), 0),
				rr.FinalSh, rr.Exp, rr.Shr)
		}
		fmt.Println("  ────────────────────────────────────────────────────────────────────────────────")
		fmt.Printf("  Key: %d repeats, 10s measurement; values as mean±95%%CI.\n", *repeats)
		fmt.Println()
	}

	saveJSON("m8", allRows)
}

// runM8Dynamic runs selected algorithms under a dynamic phased workload
// (WARMUP → BURST → STEADY → COOLDOWN cycle), measuring throughput, hit rate,
// and shard adaptation under fluctuating load.
func runM8Dynamic() {
	Banner("M8-Dynamic — Phased Workload: WARMUP → BURST → STEADY → COOLDOWN")

	type algFactory struct {
		name string
		f    func() (interface{ Run(context.Context, chan<- string) }, *algHarness)
	}
	cfgs := []algFactory{
		{staticNm(), func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(staticN()); return &staticAlg{h}, h
		}},
		{"MBR(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return &mbrAlg{h: h}, h
		}},
		{"SHARDS(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newShardsAlg(h), h
		}},
	}

	phases := DefaultDynamicPhases()
	totalDur := time.Duration(0)
	for _, p := range phases {
		totalDur += p.Duration
	}
	// Run 2 full cycles.
	runDur := totalDur * 2

	for _, cf := range cfgs {
		fmt.Printf("\n  %s:\n", cf.name)
		alg, h := cf.f()
		defer h.stop()

		decCh := make(chan string, 64)
		cleanup, _ := startAlgSafe(alg, decCh)
		go func() { for range decCh {} }()

		dw := NewDynamicWorkload(h, phases)
		runCtx, runCancel := context.WithTimeout(context.Background(), runDur)
		go dw.Run(runCtx)

		time.Sleep(10 * time.Second) // warmup
		dw.ResetStats()
		h.clearLat()

		prevOps := h.ops.Load()
		start := time.Now()
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		deadline := time.After(runDur - 10*time.Second)

	loop:
		for {
			select {
			case <-ticker.C:
				h.sample()
				curOps := h.ops.Load()
				ops := float64(curOps-prevOps) / 30.0
				prevOps = curOps
				p50, p99, _, _ := h.latStats()
				fmt.Printf("    t=%v  phase=%s  shards=%d  ops=%.0f/s  hitRate=%.1f%%  p50=%.0fus  p99=%.0fus\n",
					time.Since(start).Round(time.Second), dw.CurrentPhase(),
					h.shards.Load(), ops, dw.HitRate()*100, p50, p99)
			case <-deadline:
				break loop
			}
		}

		runCancel()
		cleanup.stopOnly(decCh)
		h.sample()
		finalSh := h.shards.Load()
		fmt.Printf("    final: shards=%d  totalOps=%d  entries=%d\n",
			finalSh, h.ops.Load(), h.entries.Load())
	}

	fmt.Println("\n  Key: Dynamic workload cycles burst→steady→cooldown. Adaptive algorithms")
	fmt.Println("       should expand during BURST and stabilize or shrink during COOLDOWN.")
	fmt.Println()
}
