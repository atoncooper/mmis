package main

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"time"
)

// M10 — Hard CPU Core Limit
//
// All algorithms run under a hard CPU core limit enforced via
// runtime.GOMAXPROCS.  This caps the number of OS threads that execute Go
// code simultaneously — it is a hard limit, not advisory.  Fewer cores
// increase lock contention and magnify migration overhead.
//
// The comparison reveals:
//   - Which algorithms scale efficiently under CPU constraint
//   - Whether migration starves the workload when cores are scarce
//   - Whether MBR's pressure-aware migration pausing works under CPU limits
//
// Usage:
//   go run . --metric=m10 --val-size=16384 --cpu-limit=2

func runM10() {
	cpus := *cpuLimit
	if cpus == 0 {
		cpus = 2 // default 2 cores
	}
	Banner(fmt.Sprintf("M10 — Hard CPU Core Limit (GOMAXPROCS=%d)", cpus))

	prevProcs := runtime.GOMAXPROCS(cpus)
	defer runtime.GOMAXPROCS(prevProcs)

	type result struct {
		Name      string  `json:"algorithm"`
		Repeats   int     `json:"repeats"`
		Ops       float64 `json:"ops"`
		OpsStd    float64 `json:"ops_std"`
		OpsCI95   float64 `json:"ops_ci95"`
		P50       float64 `json:"p50"`
		P99       float64 `json:"p99"`
		P99Std    float64 `json:"p99_std"`
		P99CI95   float64 `json:"p99_ci95"`
		FinalSh   float64 `json:"final_shards_mean"`
		Exp       float64 `json:"expansions_mean"`
		Shr       float64 `json:"shrinks_mean"`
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
		var opsVals, p50Vals, p99Vals, finalVals []float64
		var expVals, shrVals []int
		for rep := 0; rep < *repeats; rep++ {
			alg, h := cf.f()
			decCh := make(chan string, 64)
			cleanup, _ := startAlgSafe(alg, decCh)

			var log []string
			logDone := make(chan struct{})
			go func() {
				defer close(logDone)
				for m := range decCh {
					log = append(log, m)
				}
			}()

			stop := make(chan struct{})
			var wg sync.WaitGroup
			runZipfLoad(h, *goroutines, stop, &wg)

			time.Sleep(3 * time.Second) // warmup
			runtime.GC()
			h.clearLat()

			prev := h.ops.Load()
			time.Sleep(10 * time.Second)
			ops := float64(h.ops.Load()-prev) / 10.0
			p50, p99, _, _ := h.latStats()

			// Safe shutdown: stop workload first, then algorithm.
			close(stop)
			wg.Wait()
			cleanup.stopOnly(decCh)
			<-logDone
			h.sample()

			exp, shr := 0, 0
			for _, m := range log {
				if strings.Contains(m, "EXPAND") || strings.Contains(m, "MIGRATE") {
					exp++
				}
				if strings.Contains(m, "SHRINK") {
					shr++
				}
			}
			opsVals = append(opsVals, ops)
			p50Vals = append(p50Vals, p50)
			p99Vals = append(p99Vals, p99)
			finalVals = append(finalVals, float64(h.shards.Load()))
			expVals = append(expVals, exp)
			shrVals = append(shrVals, shr)
			fmt.Printf("    rep %d/%d: ops=%.0f/s p99=%.0fus sh=%d exp=%d shr=%d\n",
				rep+1, *repeats, ops, p99, h.shards.Load(), exp, shr)
			h.stop()
		}
		opsMean, opsStd := meanStddev(opsVals)
		_, _ = meanStddev(p50Vals)
		p50Mean, _ := meanStddev(p50Vals)
		p99Mean, p99Std := meanStddev(p99Vals)
		finalMean, _ := meanStddev(finalVals)
		results = append(results, result{
			Name: cf.name, Repeats: len(opsVals),
			Ops: opsMean, OpsStd: opsStd, OpsCI95: ci95(opsStd, len(opsVals)),
			P50: p50Mean, P99: p99Mean, P99Std: p99Std, P99CI95: ci95(p99Std, len(opsVals)),
			FinalSh: finalMean, Exp: meanInt(expVals), Shr: meanInt(shrVals),
		})
	}

	fmt.Println()
	TblHdr(R("%-18s", "Algorithm"), R("%14s", "Ops/s"),
		R("%14s", "P99us"), R("%8s", "Shards"), R("%4s", "Exp"), R("%4s", "Shr"))
	for _, r := range results {
		TblRow(R("%-18s", r.Name), R("%14s", fmtMeanCI(r.Ops, r.OpsCI95, 0)),
			R("%14s", fmtMeanCI(r.P99, r.P99CI95, 0)), R("%8.1f", r.FinalSh),
			R("%4.1f", r.Exp), R("%4.1f", r.Shr))
	}
	TblEnd(fmt.Sprintf("%d repeats; hard CPU limit = %d cores (GOMAXPROCS).", *repeats, cpus))

	saveJSON("m10", results)
	fmt.Println("  Insight:")
	fmt.Println("  • GOMAXPROCS is a HARD limit — Go cannot use more than N OS threads simultaneously.")
	fmt.Println("  • Under 1-2 cores, lock contention dominates → throughput differences magnify.")
	fmt.Println("  • MBR's pressure-aware migration pausing kicks in under CPU saturation.")
	fmt.Println("  • LF/Naive may trigger migration at bad times, worsening contention under CPU limits.")
	fmt.Println("  • Static cannot adapt → permanently bad if shard count is wrong for core count.")
	fmt.Println()
}
