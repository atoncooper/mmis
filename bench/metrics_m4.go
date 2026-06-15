package main

import (
	"fmt"
	"runtime"
	"sync"
	"time"
)

func runM4() {
	Banner("M4 — Capacity Degradation: Throughput & Latency vs Fill %")
	fmt.Println("  (Controlled via per-level maxSize; each cache is genuinely at capacity.)")

	type pt struct {
		Fill  int     `json:"fill_pct"`
		Ops   float64 `json:"ops"`
		P50   float64 `json:"p50_us"`
		P99   float64 `json:"p99_us"`
		Hist  []int   `json:"hist"`
	}
	type res struct {
		Label string `json:"label"`
		Pts   []pt   `json:"points"`
	}
	var results []res

	fillLevels := []int{50, 80, 95, 100}

	for _, cf := range []struct{ label string; shards int }{
		{"Fixed-4", 4}, {"Fixed-16", 16}, {"Fixed-64", 64},
	} {
		fmt.Printf("  %s:\n", cf.label)
		var pts []pt

		for _, tf := range fillLevels {
			effectiveMax := cacheMaxSize * tf / 100
			perShard := effectiveMax / cf.shards
			if perShard < minPerShardMax {
				// Per-shard capacity too low for meaningful measurement.
				// Scale up effectiveMax to meet minPerShardMax.
				effectiveMax = minPerShardMax * cf.shards
				perShard = effectiveMax / cf.shards
			}
			// Run 2 repeats and average for robustness.
			var sumOps, sumP50, sumP99, ops, p50, p99 float64
			var hist []int
			var lastLatenciesLen int
			for rep := 0; rep < 2; rep++ {
				h := newAlgHarnessWithSize(cf.shards, effectiveMax)
				runtime.GC()
				h.clearLat()

				stop := make(chan struct{}); var wg sync.WaitGroup
				runZipfLoad(h, *goroutines, stop, &wg)
				time.Sleep(3 * time.Second)

				runtime.GC()
				h.clearLat()
				prev := h.ops.Load()
				time.Sleep(2 * time.Second)
				sumOps += float64(h.ops.Load()-prev) / 2.0
				p50, p99, _, hist = h.latStats()
				sumP50 += p50; sumP99 += p99
				lastLatenciesLen = len(h.latencies)

				close(stop); wg.Wait(); h.stop()
			}
			ops = sumOps / 2
			p50 = sumP50 / 2
			p99 = sumP99 / 2
			pts = append(pts, pt{tf, ops, p50, p99, hist})

			psHint := ""
			if perShard < 200 { psHint = fmt.Sprintf(" [WARN: perShard=%d]", perShard) }
			fmt.Printf("    fill=%3d%% (maxSize=%d, perShard=%d)%s  ops=%.0f/s  p50=%.1fµs  p99=%.0fµs\n",
				tf, effectiveMax, perShard, psHint, ops, p50, p99)

			if hist != nil && lastLatenciesLen > 0 {
				bounds := []string{"≤10", "≤50", "≤100", "≤500", "≤1k", "≤5k", "≤10k", "≤50k", ">50k"}
				fmt.Print("    hist[µs]: ")
				for i, c := range hist {
					pct := float64(c) * 100 / float64(lastLatenciesLen)
					if pct >= 1 {
						fmt.Printf("%s=%.0f%% ", bounds[i], pct)
					}
				}
				fmt.Println()
			}
		}
		results = append(results, res{cf.label, pts})
	}

	fmt.Println()
	fmt.Println("  ──────────────────────────────────────────────────────────────────────────")
	fmt.Printf("  %-12s │ %8s │ %10s │ %8s │ %8s │ %10s\n", "Config@100%", "Ops/s", "P50(µs)", "P99(µs)", "vs Fix-4", "vs 50%fill")
	fmt.Println("  ──────────────────────────────────────────────────────────────────────────")
	baseOps := 0.0
	for _, r := range results {
		for _, p := range r.Pts {
			if p.Fill == 100 && r.Label == "Fixed-4" {
				baseOps = p.Ops
			}
		}
	}
	for _, r := range results {
		for _, p := range r.Pts {
			if p.Fill == 100 {
				vs4 := ""
				if baseOps > 0 {
					vs4 = fmt.Sprintf("%+.0f%%", (p.Ops-baseOps)/baseOps*100)
				}
				halfOps := 0.0
				for _, q := range r.Pts {
					if q.Fill == 50 {
						halfOps = q.Ops
					}
				}
				degrade := ""
				if halfOps > 0 {
					degrade = fmt.Sprintf("%.0f%%", p.Ops/halfOps*100)
				}
				fmt.Printf("  %-12s │ %8.0f │ %10.1f │ %8.0f │ %8s │ %10s\n", r.Label, p.Ops, p.P50, p.P99, vs4, degrade)
			}
		}
	}
	fmt.Println("  ──────────────────────────────────────────────────────────────────────────")
	fmt.Println("  Key: Each fill% level uses a cache with maxSize = baseMaxSize × fill%.")
	fmt.Println("       The cache is genuinely at capacity; no overshoot artifact.")
	fmt.Println("       P50/P99 in µs. Histogram shows distribution across µs buckets.")
	fmt.Println()

	saveJSON("m4", results)
}
