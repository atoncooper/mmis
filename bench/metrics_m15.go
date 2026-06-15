package main

import (
	"fmt"
	"runtime"
	"sync"
	"time"
)

// M15 — Stress Migration: Rapid Successive Expansions
//
// Tests the system's resilience under rapid successive structural changes.
// Expands 4→8→16→32→64→128 in rapid succession (1 s between each), measuring:
//   1. Does throughput degrade cumulatively with each expansion?
//   2. Do later expansions cost more wall time than earlier ones?
//   3. Does memory fragmentation accumulate across expansions?
//   4. Is there any evidence of migration queue buildup or deadlock?
//
// This simulates a worst-case scenario: a sudden, sustained load spike
// that triggers repeated expansions faster than the cooldown can absorb.
//
// Usage:
//   go run . --metric=m15 --val-size=16384

func runM15() {
	Banner("M15 — Stress Migration: Rapid Successive Expansions (4→...→128)")

	expansionPath := []int{4, 8, 16, 32, 64, 128}
	const settleMs = 1000

	type step struct {
		Step         int     `json:"step"`
		From         int     `json:"from"`
		To           int     `json:"to"`
		OpsPre       float64 `json:"ops_pre"`
		OpsDuring    float64 `json:"ops_during"`
		OpsPost      float64 `json:"ops_post"`
		WallMs       float64 `json:"wall_ms"`
		CumulativeMs float64 `json:"cumulative_ms"`
		DipPct       float64 `json:"dip_pct"`
		P50Pre       float64 `json:"p50_pre_us"`
		P99Pre       float64 `json:"p99_pre_us"`
		P50Dur       float64 `json:"p50_dur_us"`
		P99Dur       float64 `json:"p99_dur_us"`
		MemPreMB     float64 `json:"mem_pre_mb"`
		MemPostMB    float64 `json:"mem_post_mb"`
	}

	results := []step{}
	h := newAlgHarness(4)
	defer h.stop()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	runZipfLoad(h, *goroutines, stop, &wg)

	time.Sleep(2 * time.Second)
	runtime.GC()
	h.clearLat()

	cumulativeWall := 0.0
	prevShards := 4

	for stepIdx, targetShards := range expansionPath {
		if stepIdx == 0 {
			prevShards = targetShards
			continue
		}

		s := step{
			Step: stepIdx,
			From: prevShards,
			To:   targetShards,
		}

		h.clearLat()
		prevOps := h.ops.Load()
		time.Sleep(500 * time.Millisecond)
		s.OpsPre = float64(h.ops.Load()-prevOps) / 0.5
		s.P50Pre, s.P99Pre, _, _ = h.latStats()
		s.MemPreMB = getMem()

		h.clearLat()
		prevOps = h.ops.Load()
		_, err := h.doResize(targetShards)
		if err != nil {
			fmt.Printf("  Expand %d→%d: error %v\n", prevShards, targetShards, err)
			break
		}

		wallTime := waitRehash(h.cache, 30*time.Second)
		s.WallMs = float64(wallTime.Microseconds()) / 1000
		cumulativeWall += s.WallMs
		s.CumulativeMs = cumulativeWall

		durOps := float64(h.ops.Load()-prevOps) / maxF64(wallTime.Seconds(), 0.001)
		s.OpsDuring = durOps
		if s.OpsPre > 0 {
			s.DipPct = (s.OpsPre - durOps) / s.OpsPre * 100
		}

		s.P50Dur, s.P99Dur, _, _ = h.latStats()

		time.Sleep(time.Duration(settleMs) * time.Millisecond)
		h.clearLat()
		prevOps = h.ops.Load()
		time.Sleep(500 * time.Millisecond)
		s.OpsPost = float64(h.ops.Load()-prevOps) / 0.5
		s.MemPostMB = getMem()

		results = append(results, s)

		fmt.Printf("  %d→%d: wall=%.0fms dip=%.0f%% pre=%.0f/s dur=%.0f/s post=%.0f/s cumul=%.0fms\n",
			prevShards, targetShards, s.WallMs, s.DipPct,
			s.OpsPre, s.OpsDuring, s.OpsPost, cumulativeWall)

		prevShards = targetShards
	}

	close(stop)
	wg.Wait()
	saveJSON("m15", results)

	if len(results) == 0 {
		fmt.Println("  No results collected.")
		return
	}

	fmt.Println()
	TblHdr(R("%-10s", "Step"), R("%6s", "Wall"), R("%7s", "Dip%"),
		R("%8s", "Pre/s"), R("%8s", "Dur/s"), R("%8s", "Post/s"),
		R("%8s", "Cumul"), "Trend")
	for _, s := range results {
		firstWall := results[0].WallMs
		wallRatio := s.WallMs / maxF64(firstWall, 1)
		trend := "stable ✓"
		if wallRatio > 2.0 {
			trend = "degraded ✗"
		} else if wallRatio > 1.5 {
			trend = "slowing ⚠"
		}
		TblRow(R("%-10s", fmt.Sprintf("%d→%d", s.From, s.To)),
			R("%5.0fms", s.WallMs), R("%6.0f%%", s.DipPct),
			R("%8.0f", s.OpsPre), R("%8.0f", s.OpsDuring),
			R("%8.0f", s.OpsPost), R("%7.0fms", s.CumulativeMs), trend)
	}
	TblEnd("Stable = wall time per step does not grow. Degraded = cumulative overhead.")
	fmt.Println()

	totalSteps := len(results)
	firstThroughput := results[0].OpsPre
	lastThroughput := results[totalSteps-1].OpsPost
	throughputRetention := lastThroughput / maxF64(firstThroughput, 1) * 100

	memGrowth := results[totalSteps-1].MemPostMB - results[0].MemPreMB
	memGrowthPct := memGrowth / maxF64(results[0].MemPreMB, 1) * 100

	fmt.Println("  Stress Migration Summary:")
	fmt.Printf("  ┌──────────────────────────────────────────────────────────┐\n")
	fmt.Printf("  │ Total wall time:     %8.0f ms                          │\n", cumulativeWall)
	fmt.Printf("  │ Total steps:         %8d                                │\n", totalSteps)
	fmt.Printf("  │ Throughput retention:%7.0f%% (first→last)               │\n", throughputRetention)
	fmt.Printf("  │ Memory growth:       %+8.1f MB (%.0f%%)                  │\n", memGrowth, memGrowthPct)
	fmt.Printf("  │ Per-step wall drift: %8.2f× (last/first)               │\n",
		results[totalSteps-1].WallMs/maxF64(results[0].WallMs, 1))
	fmt.Printf("  └──────────────────────────────────────────────────────────┘\n")

	if throughputRetention > 95 && cumulativeWall < 2000 {
		fmt.Println("  Verdict: Stress-resilient — successive migrations do not compound.")
	} else if throughputRetention > 85 {
		fmt.Println("  Verdict: Acceptable — throughput degrades mildly under stress.")
	} else {
		fmt.Println("  Verdict: Degradation — successive migrations compound overhead.")
	}

	wallRatio := results[totalSteps-1].WallMs / maxF64(results[0].WallMs, 1)
	if wallRatio < 1.2 {
		fmt.Println("  Wall-time trend: CONSTANT — migration cost independent of shard count.")
	} else if wallRatio < 2.0 {
		fmt.Println("  Wall-time trend: LINEAR — migration cost grows with shard count.")
	} else {
		fmt.Println("  Wall-time trend: SUPERLINEAR — migration cost accelerates with shard count.")
	}
	fmt.Println()
}

func maxF64(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}
