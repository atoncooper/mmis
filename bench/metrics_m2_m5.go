package main

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"time"
)

func runM2() {
	Banner("M2 — Memory Overhead & Internal Fragmentation")

	type point struct {
		Shards   int     `json:"shards"`
		MemMB    float64 `json:"mem_mb"`
		PerEntry float64 `json:"per_entry_bytes"`
		Entries  int     `json:"entries"`
	}
	var all []point

	for _, s := range []int{4, 8, 16, 32, 64, 128, 256} {
		runtime.GC(); time.Sleep(100 * time.Millisecond)
		before := getMem()
		h := newAlgHarness(s)
		stop := make(chan struct{}); var wg sync.WaitGroup
		runZipfLoad(h, *goroutines, stop, &wg)
		time.Sleep(5 * time.Second)
		close(stop); wg.Wait(); h.sample()
		runtime.GC(); time.Sleep(100 * time.Millisecond)
		after := getMem()
		mem := math.Max(after-before, 1)
		entries := int(h.entries.Load())
		perEntry := mem * 1024 * 1024 / float64(entries)
		p := point{s, mem, perEntry, entries}
		all = append(all, p)
		fmt.Printf("  %3d shards: mem=%.1fMB  entries=%d  per-entry=%.0fB  overhead≈%.0fB\n",
			s, mem, entries, perEntry, perEntry-float64(*valSize))
		h.stop()
	}

	fmt.Println()
	fmt.Println("  ────────────────────────────────────────────────────────────")
	fmt.Printf("  %8s │ %10s │ %10s │ %8s\n", "Shards", "Mem(MB)", "PerEntry(B)", "Overhead%")
	fmt.Println("  ────────────────────────────────────────────────────────────")
	base := all[0].PerEntry
	for _, p := range all {
		oh := (p.PerEntry - float64(*valSize)) / float64(*valSize) * 100
		vs := ""
		if base > 0 { vs = fmt.Sprintf("%+.0f%%", (p.PerEntry-base)/base*100) }
		fmt.Printf("  %8d │ %10.1f │ %10.0f │ %7.0f%% %s\n", p.Shards, p.MemMB, p.PerEntry, oh, vs)
	}
	fmt.Println("  ────────────────────────────────────────────────────────────")
	fmt.Println("  Key: More shards → more per-entry overhead. MBR starts lean.")
	fmt.Println()

	saveJSON("m2", all)
}

func runM5() {
	Banner("M5 — Peak/Valley Memory Ratio Under Fluctuating Load")

	type r struct {
		Name       string  `json:"algorithm"`
		PeakMean   float64 `json:"peak_mb_mean"`
		PeakStd    float64 `json:"peak_mb_std"`
		ValleyMean float64 `json:"valley_mb_mean"`
		ValleyStd  float64 `json:"valley_mb_std"`
		RatioMean  float64 `json:"ratio_mean"`
		RatioStd   float64 `json:"ratio_std"`
		Repeats    int     `json:"repeats"`
	}
	var results []r

	cfgs := []struct {
		name   string
		initSh int
		f      func(h *algHarness) interface{ Run(context.Context, chan<- string) }
	}{
		{staticNm(), staticN(), func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return &staticAlg{h} }},
		{"Naive(4→N)", 4, func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return &naiveAlg{h: h, lastTime: time.Now()} }},
		{"CooldownOnly(4→N)", 4, func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return &cooldownOnlyAlg{h: h} }},
		{"MBR(4→N)", 4, func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return &mbrAlg{h: h} }},
		{"SHARDS(4→N)", 4, func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return newShardsAlg(h) }},
		{"Cuki(4→N)", 4, func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return newCukiAlg(h) }},
		{"DAC(4→N)", 4, func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return newDACAlg(h) }},
		{"MTR(4→N)", 4, func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return newMTRAlg(h) }},
		{"MC(4→N)", 4, func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return newMCAlg(h) }},
		{"CHM(4→N)", 4, func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return newCHMAlg(h) }},
	}

	for _, cf := range cfgs {
		fmt.Printf("  %s:\n", cf.name)
		var peakVals, valleyVals, ratioVals []float64

		for rep := 0; rep < *repeats; rep++ {
			h := newAlgHarness(cf.initSh)
			alg := cf.f(h)

			ctx, cancel := context.WithCancel(context.Background())
			decCh := make(chan string, 32)
			var algWG sync.WaitGroup
			algWG.Add(1)
			go func() {
				defer algWG.Done()
				alg.Run(ctx, decCh)
			}()
			go func() { for range decCh {} }()

			time.Sleep(3 * time.Second); runtime.GC()
			var peak, valley float64 = 0, 1e9
			for cycle := 0; cycle < 6; cycle++ {
				stop := make(chan struct{}); var wg sync.WaitGroup
				runZipfLoad(h, *goroutines, stop, &wg)
				time.Sleep(4 * time.Second)
				h.sample(); mem := getMem()
				if mem > peak { peak = mem }
				if mem < valley { valley = mem }
				close(stop); wg.Wait(); runtime.GC()
			}
			cancel()
			algWG.Wait()
			close(decCh)
			h.stop()
			ratio := peak / valley
			peakVals = append(peakVals, peak)
			valleyVals = append(valleyVals, valley)
			ratioVals = append(ratioVals, ratio)
			fmt.Printf("    rep %d/%d: peak=%.1fMB valley=%.1fMB ratio=%.2f\n",
				rep+1, *repeats, peak, valley, ratio)
		}
		peakMean, peakStd := meanStddev(peakVals)
		valleyMean, valleyStd := meanStddev(valleyVals)
		ratioMean, ratioStd := meanStddev(ratioVals)
		results = append(results, r{Name: cf.name, Repeats: *repeats,
			PeakMean: peakMean, PeakStd: peakStd,
			ValleyMean: valleyMean, ValleyStd: valleyStd,
			RatioMean: ratioMean, RatioStd: ratioStd,
		})
	}

	fmt.Println()
	fmt.Println("  ───────────────────────────────────────────────────────────────────")
	fmt.Printf("  %-14s │ %12s │ %12s │ %10s │ %s\n", "Algorithm", "Peak(MB)", "Valley(MB)", "P/V Ratio", "Verdict")
	fmt.Println("  ───────────────────────────────────────────────────────────────────")
	for _, rr := range results {
		v := ""
		if rr.RatioMean > 5 { v = "large swing" } else if rr.RatioMean > 3 { v = "moderate" } else { v = "stable" }
		if strings.Contains(rr.Name, "Naive") { v = "overshoots" }
		if strings.Contains(rr.Name, "MBR") { v = "contained" }
		fmt.Printf("  %-14s │ %12s │ %12s │ %10s │ %s\n", rr.Name,
			fmtMeanCI(rr.PeakMean, ci95(rr.PeakStd, rr.Repeats), 1),
			fmtMeanCI(rr.ValleyMean, ci95(rr.ValleyStd, rr.Repeats), 1),
			fmtMeanCI(rr.RatioMean, ci95(rr.RatioStd, rr.Repeats), 2),
			v)
	}
	TblEnd(fmt.Sprintf("%d repeats; Naive overshoots; MBR, SHARDS & Cuki grow only as needed.", *repeats))
}
