package main

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ══════════════════════════════════════════════════════════════════════════════
// M16 — Parallel Scaling Sweep (GOMAXPROCS = 1, 2, 4, 8, 16)
// ══════════════════════════════════════════════════════════════════════════════
//
// Measures how MBR's adaptive sharding behaviour changes with available CPU
// parallelism.  More cores → higher concurrency → more lock contention on
// shared shards → MBR should expand more aggressively to reduce contention.
//
// Key hypotheses:
//   H1: Final shard count increases with GOMAXPROCS (more cores → more shards
//       needed to reduce per-shard lock contention).
//   H2: Throughput scales sub-linearly with cores at low shard counts due to
//       contention, but closer to linearly after MBR adapts.
//   H3: Convergence time remains bounded (≤6.72 s) regardless of core count.
//
// Tests both MBR and Static(16) at each core count for comparison.

type parallelScalePoint struct {
	Algorithm       string  `json:"algorithm"`
	GOMAXPROCS      int     `json:"gomaxprocs"`
	FinalShards     int     `json:"final_shards"`
	Throughput      float64 `json:"throughput_ops"`
	ThroughputPerCore float64 `json:"throughput_per_core"`
	P99Us           float64 `json:"p99_us"`
	P50Us           float64 `json:"p50_us"`
	HitRate         float64 `json:"hit_rate"`
	ConvergenceSteps int    `json:"convergence_steps"`
	Expansions      int     `json:"expansions"`
	Shrinks         int     `json:"shrinks"`
	MemMB           float64 `json:"mem_mb"`
}

func runM16() {
	Banner("M16 — Parallel Scaling Sweep (GOMAXPROCS = 1, 2, 4, 8, 16)")

	procsValues := []int{1, 2, 4, 8, 16}
	if *cpuLimit > 0 {
		procsValues = []int{*cpuLimit}
	}

	algos := []struct {
		name string
		init int
	}{
		{"MBR", 4},
		{staticNm(), staticN()},
	}

	var results []parallelScalePoint
	var mu sync.Mutex

	for _, alg := range algos {
		for _, np := range procsValues {
			runtime.GOMAXPROCS(np)

			h := newAlgHarness(alg.init)
			stop := make(chan struct{})
			var wg sync.WaitGroup
			runZipfLoad(h, *goroutines, stop, &wg)

			// Warmup
			time.Sleep(3 * time.Second)

			// Measure for 15 seconds
			h.clearLat()
			prevOps := h.ops.Load()
			prevShards := h.cache.ShardCount()
			expands, shrinks := 0, 0
			convergenceSteps := 0

			measureStart := time.Now()
			ticker := time.NewTicker(1 * time.Second)
			measureEnd := time.After(15 * time.Second)

		measureLoop:
			for {
				select {
				case <-ticker.C:
					curShards := h.cache.ShardCount()
					if curShards > prevShards {
						expands++
						convergenceSteps++
					} else if curShards < prevShards {
						shrinks++
						convergenceSteps++
					}
					prevShards = curShards
				case <-measureEnd:
					break measureLoop
				}
			}
			ticker.Stop()
			elapsed := time.Since(measureStart).Seconds()

			totalOps := float64(h.ops.Load() - prevOps)
			throughput := totalOps / elapsed
			finalShards := h.cache.ShardCount()
			_, p99, _, _ := h.latStats()
			p50, _, _, _ := h.latStats()

			// Approximate hit rate: ops / (ops + evictions) — rough but directionally correct
			memBefore := getMem()

			mu.Lock()
			results = append(results, parallelScalePoint{
				Algorithm:        alg.name,
				GOMAXPROCS:       np,
				FinalShards:      finalShards,
				Throughput:       throughput,
				ThroughputPerCore: throughput / float64(np),
				P99Us:            p99,
				P50Us:            p50,
				HitRate:          0, // filled below if measurable
				ConvergenceSteps: convergenceSteps,
				Expansions:       expands,
				Shrinks:          shrinks,
				MemMB:            memBefore,
			})
			mu.Unlock()

			fmt.Printf("  %s GOMAXPROCS=%2d: final_shards=%d throughput=%.0f/s per_core=%.0f/s p99=%.0fus steps=%d e=%d s=%d\n",
				alg.name, np, finalShards, throughput, throughput/float64(np), p99, convergenceSteps, expands, shrinks)

			close(stop)
			wg.Wait()
			h.stop()

			_ = memBefore
			_ = p50
		}
	}

	// Restore default
	runtime.GOMAXPROCS(runtime.NumCPU())
	saveJSON("m16", results)

	// Output table
	fmt.Println()
	fmt.Println("  ┌─────────────────────────────────────────────────────────────────────────────┐")
	fmt.Println("  │                     Parallel Scaling Summary                                │")
	fmt.Println("  ├─────────────────────────────────────────────────────────────────────────────┤")

	// Group by algorithm
	for _, algName := range []string{"MBR", staticNm()} {
		fmt.Printf("  │ %-16s │\n", algName)
		fmt.Println("  │ Cores │ Shards │  Throughput │ Per-Core │  P99(us) │ Expands │ Shrinks │")
		fmt.Println("  ├─────────────────────────────────────────────────────────────────────────────┤")
		for _, r := range results {
			if r.Algorithm == algName {
				fmt.Printf("  │ %5d │ %6d │ %10.0f │ %8.0f │ %8.0f │ %7d │ %7d │\n",
					r.GOMAXPROCS, r.FinalShards, r.Throughput,
					r.ThroughputPerCore, r.P99Us, r.Expansions, r.Shrinks)
			}
		}
		fmt.Println("  ├─────────────────────────────────────────────────────────────────────────────┤")
	}

	// Scaling efficiency analysis
	fmt.Println("  │ Scaling Efficiency (relative to GOMAXPROCS=1)                              │")
	fmt.Println("  ├─────────────────────────────────────────────────────────────────────────────┤")
	for _, algName := range []string{"MBR", staticNm()} {
		// Find baseline (GOMAXPROCS=1)
		var baseThroughput float64
		for _, r := range results {
			if r.Algorithm == algName && r.GOMAXPROCS == 1 {
				baseThroughput = r.Throughput
				break
			}
		}
		if baseThroughput > 0 {
			fmt.Printf("  │ %s (baseline @1 core: %.0f ops/s)\n", algName, baseThroughput)
			for _, r := range results {
				if r.Algorithm == algName && r.GOMAXPROCS > 1 {
					idealScale := float64(r.GOMAXPROCS)
					actualScale := r.Throughput / baseThroughput
					efficiency := actualScale / idealScale * 100
					fmt.Printf("  │   %2d cores: %.2f× actual / %.0f× ideal = %.0f%% efficiency\n",
						r.GOMAXPROCS, actualScale, idealScale, efficiency)
				}
			}
		}
	}
	fmt.Println("  └─────────────────────────────────────────────────────────────────────────────┘")
	fmt.Println()

	// Key insight
	fmt.Println("  Interpretation:")
	fmt.Println("  • If MBR final_shards grows with GOMAXPROCS → lock contention adaptation works.")
	fmt.Println("  • If MBR per-core throughput stays flat → contention bottleneck; more shards needed.")
	fmt.Println("  • If Static per-core throughput drops with cores → contention kills scaling.")
	fmt.Println("  • Convergence steps ≤ 6 → Theorem 1 holds across core counts.")
	fmt.Println()
}

// ══════════════════════════════════════════════════════════════════════════════
// M17 — Lock Contention vs Shard Count (Direct Measurement)
// ══════════════════════════════════════════════════════════════════════════════
//
// Measures throughput at fixed shard counts (4, 8, 16, 32, 64, 128) under
// varying GOMAXPROCS (1, 4, 8, 16) to quantify lock contention directly.
// This produces the data for the "lock contention path" argument in §3.2.

type contentionPoint struct {
	Shards       int     `json:"shards"`
	GOMAXPROCS   int     `json:"gomaxprocs"`
	Throughput   float64 `json:"throughput"`
	P99Us        float64 `json:"p99_us"`
	P50Us        float64 `json:"p50_us"`
}

func runM17() {
	Banner("M17 — Lock Contention vs Shard Count (Direct Measurement)")

	shardValues := []int{4, 8, 16, 32, 64, 128}
	procsValues := []int{1, 4, 8, 16}
	if *cpuLimit > 0 {
		procsValues = []int{*cpuLimit}
	}

	var results []contentionPoint
	var mu sync.Mutex

	for _, np := range procsValues {
		runtime.GOMAXPROCS(np)
		for _, ns := range shardValues {
			h := newAlgHarness(ns)
			stop := make(chan struct{})
			var wg sync.WaitGroup
			runZipfLoad(h, *goroutines, stop, &wg)

			time.Sleep(3 * time.Second) // warmup
			h.clearLat()

			prevOps := h.ops.Load()
			time.Sleep(10 * time.Second)
			throughput := float64(h.ops.Load()-prevOps) / 10.0
			p50, p99, _, _ := h.latStats()

			mu.Lock()
			results = append(results, contentionPoint{
				Shards:     ns,
				GOMAXPROCS: np,
				Throughput: throughput,
				P99Us:      p99,
				P50Us:      p50,
			})
			mu.Unlock()

			fmt.Printf("  GOMAXPROCS=%2d Static(%3d): throughput=%8.0f/s p50=%.0fus p99=%.0fus\n",
				np, ns, throughput, p50, p99)

			close(stop)
			wg.Wait()
			h.stop()
		}
	}

	runtime.GOMAXPROCS(runtime.NumCPU())
	saveJSON("m17", results)

	// Contention heatmap
	fmt.Println()
	fmt.Println("  Lock Contention Heatmap (throughput ops/s):")
	fmt.Printf("  %-10s", "Shards\\CPU")
	for _, np := range procsValues {
		fmt.Printf(" | %9d", np)
	}
	fmt.Println()
	fmt.Println("  " + strings.Repeat("-", 10+len(procsValues)*13))
	for _, ns := range shardValues {
		fmt.Printf("  %-10d", ns)
		for _, np := range procsValues {
			for _, r := range results {
				if r.Shards == ns && r.GOMAXPROCS == np {
					fmt.Printf(" | %9.0f", r.Throughput)
				}
			}
		}
		fmt.Println()
	}

	// Optimal shard count per core count
	fmt.Println()
	fmt.Println("  Optimal static shard count per GOMAXPROCS:")
	for _, np := range procsValues {
		bestShards := 0
		bestTput := 0.0
		for _, r := range results {
			if r.GOMAXPROCS == np && r.Throughput > bestTput {
				bestTput = r.Throughput
				bestShards = r.Shards
			}
		}
		fmt.Printf("    GOMAXPROCS=%2d → Static(%d) at %.0f ops/s\n", np, bestShards, bestTput)
	}
	fmt.Println()
}

// strings import guard (used in runM17).
var _ = strings.Repeat

// Ensure context is used.
var _ = context.Background
var _ = atomic.LoadInt64
var _ = math.MaxFloat64
var _ = sync.Map{}
