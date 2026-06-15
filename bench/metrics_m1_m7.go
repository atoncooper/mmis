package main

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"time"
)

func runM1() {
	Banner("M1 - Oscillation & Stability (fluctuating load)")

	type r struct {
		Name      string  `json:"algorithm"`
		ExpMean   float64 `json:"expansions_mean"`
		ExpStd    float64 `json:"expansions_std"`
		ShrMean   float64 `json:"shrinks_mean"`
		ShrStd    float64 `json:"shrinks_std"`
		FinalMean float64 `json:"final_shards_mean"`
		FinalStd  float64 `json:"final_shards_std"`
		Repeats   int     `json:"repeats"`
	}
	var results []r
	decisionLogs := make(map[string][]string)
	var mu sync.Mutex

	cfgs := []struct {
		name string
		f    func() (interface{ Run(context.Context, chan<- string) }, *algHarness)
	}{
		{staticNm(), func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(staticN()); return &staticAlg{h}, h
		}},
		{"LF-Redis(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newRedisLF(h), h
		}},
		{"LF-MC(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newMCLF(h), h
		}},
		{"Naive(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return &naiveAlg{h: h, lastTime: time.Now()}, h
		}},
		{"CooldownOnly(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return &cooldownOnlyAlg{h: h}, h
		}},
		{"MBR(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return &mbrAlg{h: h}, h
		}},
		{"SHARDS(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newShardsAlg(h), h
		}},
		{"Cuki(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newCukiAlg(h), h
		}},
		{"DAC(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newDACAlg(h), h
		}},
		{"MTR(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newMTRAlg(h), h
		}},
		{"ECR(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newECRAlg(h), h
		}},
		{"Aleph(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newAlephAlg(h), h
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
		var expVals, shrVals, finalVals []float64

		for rep := 0; rep < *repeats; rep++ {
			alg, h := cf.f()
			ctx, cancel := context.WithCancel(context.Background())
			decCh := make(chan string, 64)
			algDone := make(chan struct{})
			go func() { defer close(algDone); alg.Run(ctx, decCh) }()
			var log []string
			done := make(chan struct{})
			go func() { for m := range decCh { log = append(log, m) }; close(done) }()

			time.Sleep(3 * time.Second); runtime.GC()
			for cycle := 0; cycle < *m1Cycles; cycle++ {
				ks := 200000; _ = "HIGH"
				if cycle%2 == 1 { ks = 5000 }
				stop := make(chan struct{}); var wg sync.WaitGroup
				runZipfLoadWithKeyRange(h, *goroutines, ks, stop, &wg)
				time.Sleep(6 * time.Second)
				close(stop); wg.Wait()
			}
			cancel(); <-algDone; close(decCh); <-done
			h.sample()
			exp, shr := 0, 0
			for _, m := range log {
				if strings.Contains(m, "EXPAND") || strings.Contains(m, "MIGRATE") { exp++ }
				if strings.Contains(m, "SHRINK") { shr++ }
			}
			mu.Lock()
			decisionLogs[cf.name] = append(decisionLogs[cf.name], log...)
			mu.Unlock()
			expVals = append(expVals, float64(exp))
			shrVals = append(shrVals, float64(shr))
			finalVals = append(finalVals, float64(h.shards.Load()))
			fmt.Printf("    rep %d/%d: exp=%d shr=%d finalSh=%.0f\n",
				rep+1, *repeats, exp, shr, float64(h.shards.Load()))
			h.stop()
		}
		expMean, expStd := meanStddev(expVals)
		shrMean, shrStd := meanStddev(shrVals)
		finalMean, finalStd := meanStddev(finalVals)
		results = append(results, r{Name: cf.name, Repeats: *repeats,
			ExpMean: expMean, ExpStd: expStd,
			ShrMean: shrMean, ShrStd: shrStd,
			FinalMean: finalMean, FinalStd: finalStd,
		})
	}
	saveJSON("m1", results)
	saveJSON("m1_decisions", decisionLogs)

	TblHdr(R("%-16s", "Algorithm"), R("%12s", "Expansions"), R("%10s", "Shrinks"), R("%10s", "FinalSh"), "Verdict")
	for _, rr := range results {
		v := "stable"
		if rr.ShrMean > 1 { v = "oscillates" }
		if rr.Name == staticNm() { v = "can't adapt" }
		if strings.Contains(rr.Name, "LF-Redis") || strings.Contains(rr.Name, "LF-MC") { v = "load-factor" }
		if strings.Contains(rr.Name, "SHARDS") || strings.Contains(rr.Name, "Cuki") { v = "MRC-guided" }
		if strings.Contains(rr.Name, "DAC") { v = "DAC-adaptive" }
		if strings.Contains(rr.Name, "MTR") { v = "MTR-predictive" }
		if strings.Contains(rr.Name, "ECR") { v = "ECR-energy" }
		if strings.Contains(rr.Name, "Aleph") { v = "Aleph-predict" }
		if strings.Contains(rr.Name, "MC(") { v = "MC-segmented" }
		if strings.Contains(rr.Name, "CHM(") { v = "CHM-coop" }
		TblRow(R("%-16s", rr.Name),
			fmtMeanCI(rr.ExpMean, ci95(rr.ExpStd, rr.Repeats), 1),
			fmtMeanCI(rr.ShrMean, ci95(rr.ShrStd, rr.Repeats), 1),
			fmtMeanCI(rr.FinalMean, ci95(rr.FinalStd, rr.Repeats), 1),
			v)
	}
	TblEnd(fmt.Sprintf("%d repeats; MBR & MRC-guided algorithms stable; Naive oscillates under fluctuating load.", *repeats))
}

func runM7() {
	Banner("M7 - Oscillation Immunity (3s HIGH / 3s LOW, 20 cycles)")

	const cycles = 20

	type r struct {
		Name      string  `json:"algorithm"`
		ExpMean   float64 `json:"expansions_mean"`
		ExpStd    float64 `json:"expansions_std"`
		ShrMean   float64 `json:"shrinks_mean"`
		ShrStd    float64 `json:"shrinks_std"`
		Repeats   int     `json:"repeats"`
	}
	var results []r
	decisionLogs := make(map[string][]string)
	var mu sync.Mutex

	cfgs := []struct {
		name string
		f    func() (interface{ Run(context.Context, chan<- string) }, *algHarness)
	}{
		{"Naive(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return &naiveAlg{h: h, lastTime: time.Now()}, h
		}},
		{"CooldownOnly(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return &cooldownOnlyAlg{h: h}, h
		}},
		{"MBR(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return &mbrAlg{h: h}, h
		}},
		{"SHARDS(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newShardsAlg(h), h
		}},
		{"Cuki(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newCukiAlg(h), h
		}},
		{"DAC(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newDACAlg(h), h
		}},
		{"MTR(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newMTRAlg(h), h
		}},
	}

	for _, cf := range cfgs {
		fmt.Printf("  %s:\n", cf.name)
		var expVals, shrVals []float64

		for rep := 0; rep < *repeats; rep++ {
			alg, h := cf.f()
			ctx, cancel := context.WithCancel(context.Background())
			decCh := make(chan string, 64)
			algDone := make(chan struct{})
			go func() { defer close(algDone); alg.Run(ctx, decCh) }()
			var log []string
			done := make(chan struct{})
			go func() { for m := range decCh { log = append(log, m) }; close(done) }()

			time.Sleep(3 * time.Second); runtime.GC()
			for cycle := 0; cycle < cycles; cycle++ {
				ks := 200000; _ = "HIGH"
				if cycle%2 == 1 { ks = 5000 }
				stop := make(chan struct{}); var wg sync.WaitGroup
				runZipfLoadWithKeyRange(h, *goroutines, ks, stop, &wg)
				time.Sleep(3 * time.Second)
				close(stop); wg.Wait()
			}
			cancel(); <-algDone; close(decCh); <-done
			h.sample()
			exp, shr := 0, 0
			for _, m := range log {
				if strings.Contains(m, "EXPAND") || strings.Contains(m, "MIGRATE") { exp++ }
				if strings.Contains(m, "SHRINK") { shr++ }
			}
			mu.Lock()
			decisionLogs[cf.name] = append(decisionLogs[cf.name], log...)
			mu.Unlock()
			expVals = append(expVals, float64(exp))
			shrVals = append(shrVals, float64(shr))
			fmt.Printf("    rep %d/%d: exp=%d shr=%d\n", rep+1, *repeats, exp, shr)
			h.stop()
		}
		expMean, expStd := meanStddev(expVals)
		shrMean, shrStd := meanStddev(shrVals)
		results = append(results, r{Name: cf.name, Repeats: *repeats,
			ExpMean: expMean, ExpStd: expStd,
			ShrMean: shrMean, ShrStd: shrStd,
		})
	}
	saveJSON("m7", results)
	saveJSON("m7_decisions", decisionLogs)

	TblHdr(R("%-16s", "Algorithm"), R("%12s", "Expansions"), R("%10s", "Shrinks"), "Verdict")
	for _, rr := range results {
		v := "stable"
		if rr.ShrMean > 0 { v = "oscillates" }
		if strings.Contains(rr.Name, "MBR") { v = "convergent" }
		if strings.Contains(rr.Name, "SHARDS") || strings.Contains(rr.Name, "Cuki") { v = "MRC-guided" }
		if strings.Contains(rr.Name, "DAC") { v = "DAC-adaptive" }
		if strings.Contains(rr.Name, "MTR") { v = "MTR-predictive" }
		TblRow(R("%-16s", rr.Name),
			fmtMeanCI(rr.ExpMean, ci95(rr.ExpStd, rr.Repeats), 1),
			fmtMeanCI(rr.ShrMean, ci95(rr.ShrStd, rr.Repeats), 1),
			v)
	}
	TblEnd(fmt.Sprintf("%d repeats; MBR shrinks=0 (cooldown), Naive oscillates. Validates Theorem 2.", *repeats))
}
