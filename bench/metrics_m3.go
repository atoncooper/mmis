package main

import (
	"fmt"
	"sync"
	"time"
)

func runM3() {
	Banner("M3 — Expansion Pause: Resize Latency & Throughput Dip")

	type r struct {
		Name    string  `json:"name"`
		WallMs  float64 `json:"wall_ms"`
		DipPct  float64 `json:"dip_pct"`
		WallStd float64 `json:"wall_std"`
		DipStd  float64 `json:"dip_std"`
	}
	var results []r
	const repeats = 3

	for _, t := range []struct{ name string; from, to int }{
		{"Incremental 4→8", 4, 8},
		{"Incremental 8→16", 8, 16},
		{"Large jump 4→64", 4, 64},
	} {
		var wallTimes, dips []float64
		fmt.Printf("  %s:\n", t.name)

		for rep := 0; rep < repeats; rep++ {
			h := newAlgHarness(t.from)
			stop := make(chan struct{}); var wg sync.WaitGroup
			runZipfLoad(h, *goroutines, stop, &wg)

			// Warmup
			time.Sleep(2 * time.Second)

			// Steady-state throughput before resize
			prev := h.ops.Load()
			time.Sleep(2 * time.Second)
			steady := float64(h.ops.Load()-prev) / 2.0

			// Initiate resize (returns instantly) then wait for migration to finish
			_, err := h.doResize(t.to)
			if err != nil {
				fmt.Printf("    rep %d: error: %v\n", rep+1, err)
				close(stop); wg.Wait(); h.stop()
				continue
			}

			// Measure ops during the rehash window
			prev = h.ops.Load()
			wallTime := waitRehash(h.cache, 30*time.Second)
			durOps := float64(h.ops.Load()-prev) / wallTime.Seconds()

			dipPct := (steady - durOps) / steady * 100
			wallTimes = append(wallTimes, float64(wallTime.Microseconds())/1000)
			dips = append(dips, dipPct)

			fmt.Printf("    rep %d: wall=%.0fms  steady=%.0f/s  during=%.0f/s  dip=%.1f%%\n",
				rep+1, float64(wallTime.Microseconds())/1000, steady, durOps, dipPct)

			close(stop); wg.Wait(); h.stop()
		}

		meanW, stdW := meanStddev(wallTimes)
		meanD, stdD := meanStddev(dips)
		results = append(results, r{t.name, meanW, meanD, stdW, stdD})
	}

	fmt.Println()
	fmt.Println("  ───────────────────────────────────────────────────────────────────────")
	fmt.Printf("  %-24s │ %12s │ %10s │ %s\n", "Operation", "Wall(ms)", "Dip(%)", "Impact")
	fmt.Println("  ───────────────────────────────────────────────────────────────────────")
	for _, rr := range results {
		imp := "low ✓"
		// Wall time < 100ms: user impact negligible regardless of dip
		// Wall time 100ms-1s: moderate impact if dip > 30%
		// Wall time > 1s: high impact
		if rr.WallMs > 1000 {
			imp = "high ✗"
		} else if rr.WallMs > 100 && rr.DipPct > 30 {
			imp = "med"
		}
		fmt.Printf("  %-24s │ %7.1f±%.1f │ %7.1f±%.1f │ %s\n", rr.Name, rr.WallMs, rr.WallStd, rr.DipPct, rr.DipStd, imp)
	}
	fmt.Println("  ───────────────────────────────────────────────────────────────────────")
	fmt.Println("  Key: Wall = end-to-end migration time (initiation + incremental rehash).")
	fmt.Println("       Dip  = throughput drop during the rehash window only (not diluted).")
	fmt.Println("       Short wall (<100ms) → negligible user impact even at high dip %.")
	fmt.Println("       Values are mean ± stddev over", repeats, "repeats.")
	fmt.Println()

	saveJSON("m3", results)
}
