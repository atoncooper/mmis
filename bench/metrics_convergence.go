package main

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/atoncooper/mmis/mmis"
)

// ══════════════════════════════════════════════════════════════════════════════
// S7 — Convergence Time Validation (Theorem 1 Empirical Check)
// ══════════════════════════════════════════════════════════════════════════════

func runS7() {
	Banner("S7 — Convergence Time Validation (Theorem 1 Empirical Check)")

	const (
		boundSec     = 6.72
		maxSteps     = 6
		stabilityWin = 10
	)

	type s7result struct {
		Algorithm       string  `json:"algorithm"`
		Direction       string  `json:"direction"`
		FromShards      int     `json:"from_shards"`
		ToShards        int     `json:"to_shards"`
		ConvergenceSec  float64 `json:"convergence_sec"`
		Steps           int     `json:"steps"`
		WallPerStepMs   float64 `json:"wall_per_step_ms"`
		BoundSec        float64 `json:"bound_sec"`
		BoundSatisfied  bool    `json:"bound_satisfied"`
		FinalThroughput float64 `json:"final_throughput"`
	}

	tests := []struct {
		desc string
		dir  string
		from int
	}{
		{"Cold start 4→k* (Zipf burst)", "expand", 4},
		{"Warm start 16→k* (Zipf burst)", "expand", 16},
		{"Over-provisioned 128→k* (light Zipf)", "shrink", 128},
	}

	var results []s7result

	for _, tc := range tests {
		h := newAlgHarness(tc.from)
		pid := mmis.NewPIDController(mmis.DefaultPIDConfig())
		matrix := mmis.NewFeatureMatrix(120)
		provider := mmis.NewDefaultStatsProvider(h.cache, h.mon, pid)
		h.cache.SetObserver(provider.Observer())
		cfg := mmis.MigratorConfig{
			CheckInterval:       100 * time.Millisecond,
			MaxMigrationTime:    2 * time.Minute,
			PauseOnCPUThreshold: 0.95,
			PauseOnMemThreshold: 0.95,
			TargetLoadPerShard:  targetPerShd,
			TargetMemoryPerShard: targetMemPerShd,
			MinShards:           minShards,
			MaxShards:           maxShards,
		}

		ctx, cancel := context.WithCancel(context.Background())
		decCh := make(chan mmis.DecisionEvent, 32)
		execCh := make(chan mmis.DecisionEvent, 32)
		var decDone, execDone, fwdDone sync.WaitGroup

		decDone.Add(1)
		go func() {
			defer decDone.Done()
			mmis.RunDecisionLoop(ctx, provider, matrix, decCh,
				mmis.WithInterval(500*time.Millisecond),
				mmis.WithMatrixCapacity(120),
				mmis.WithPID(mmis.DefaultPIDConfig()),
				mmis.WithWeights(mmis.DefaultWeights()),
				mmis.WithMigratorConfig(cfg))
		}()

		execDone.Add(1)
		go func() {
			defer execDone.Done()
			mmis.RunMigrationExecutor(ctx, execCh, h.cache, h.mon, provider, cfg)
		}()

		fwdDone.Add(1)
		go func() {
			defer fwdDone.Done()
			for e := range decCh {
				select {
				case execCh <- e:
				case <-ctx.Done():
					return
				default:
				}
			}
		}()

		// Run Zipf load to create eviction pressure (SET-only, hit rate ≈ 0).
		stop := make(chan struct{})
		var loadWg sync.WaitGroup
		runZipfLoad(h, *goroutines, stop, &loadWg)
		time.Sleep(500 * time.Millisecond)

		// Measure convergence: monitor shard count every 100 ms.
		t0 := time.Now()
		prevShards := h.cache.ShardCount()
		steps := 0
		var lastChange time.Time
		stableCount := 0

		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		deadline := time.After(60 * time.Second)

	convergeLoop:
		for {
			select {
			case <-ticker.C:
				cur := h.cache.ShardCount()
				if cur != prevShards {
					steps++
					prevShards = cur
					stableCount = 0
					lastChange = time.Now()
				} else {
					stableCount++
				}
				if stableCount >= stabilityWin && steps > 0 &&
					time.Since(lastChange) > 2*time.Second {
					break convergeLoop
				}
			case <-deadline:
				break convergeLoop
			}
		}

		convSec := time.Since(t0).Seconds()
		finalShards := h.cache.ShardCount()

		// Throughput snapshot (load still running).
		prevOps := h.ops.Load()
		time.Sleep(2 * time.Second)
		finalThroughput := float64(h.ops.Load()-prevOps) / 2.0

		// Cleanup.
		close(stop)
		loadWg.Wait()
		cancel()
		decDone.Wait()
		close(decCh)
		fwdDone.Wait()
		execDone.Wait()
		close(execCh)
		h.sample()

		results = append(results, s7result{
			Algorithm:       "MBR",
			Direction:       tc.dir,
			FromShards:      tc.from,
			ToShards:        finalShards,
			ConvergenceSec:  convSec,
			Steps:           steps,
			WallPerStepMs:   convSec / maxF64(float64(steps), 1) * 1000,
			BoundSec:        boundSec,
			BoundSatisfied:  convSec <= boundSec && steps <= maxSteps && steps > 0,
			FinalThroughput: finalThroughput,
		})

		fmt.Printf("  MBR %s: %d→%d shards, %.2fs, %d steps, bound=%v, throughput=%.0f/s\n",
			tc.desc, tc.from, finalShards, convSec, steps,
			convSec <= boundSec && steps <= maxSteps && steps > 0, finalThroughput)

		h.stop()
	}

	saveJSON("s7", results)

	fmt.Println()
	TblHdr(R("%-28s", "Test"), R("%6s", "From"), R("%6s", "To"),
		R("%7s", "Steps"), R("%8s", "Time(s)"), R("%8s", "Bound"),
		R("%10s", "Satisfied?"), R("%10s", "Thruput/s"))
	for _, r := range results {
		sat := "no ✗"
		if r.BoundSatisfied {
			sat = "YES ✓"
		}
		desc := fmt.Sprintf("%s %s", r.Algorithm, r.Direction)
		TblRow(R("%-28s", desc), R("%6d", r.FromShards), R("%6d", r.ToShards),
			R("%7d", r.Steps), R("%8.2f", r.ConvergenceSec), R("%7.1fs", r.BoundSec),
			R("%10s", sat), R("%10.0f", r.FinalThroughput))
	}
	TblEnd("Theorem 1 bound: ≤6 steps, ≤6.72 s. MBR must satisfy both.")

	mbrSatisfied := 0
	mbrTotal := 0
	for _, r := range results {
		if r.Algorithm == "MBR" {
			mbrTotal++
			if r.BoundSatisfied {
				mbrSatisfied++
			}
		}
	}
	fmt.Printf("\n  MBR bound satisfaction: %d/%d tests\n", mbrSatisfied, mbrTotal)
	if mbrSatisfied == mbrTotal {
		fmt.Println("  ✓ Theorem 1 empirically validated for all tested conditions.")
	} else {
		fmt.Println("  ⚠ Some conditions exceeded the theoretical bound — investigate.")
	}
	fmt.Println()
}

// ══════════════════════════════════════════════════════════════════════════════
// S8 — Convergence Step Timeline (Detailed Trace)
// ══════════════════════════════════════════════════════════════════════════════

type convergenceTrace struct {
	Algorithm string    `json:"algorithm"`
	From      int       `json:"from"`
	Trace     []s8Point `json:"trace"`
}

type s8Point struct {
	ElapsedMs float64 `json:"elapsed_ms"`
	Shards    int     `json:"shards"`
	Ops       float64 `json:"ops"`
}

func runS8() {
	Banner("S8 — Convergence Step Timeline (100 ms trace)")

	var allTraces []convergenceTrace

	tests := []struct {
		desc string
		from int
	}{
		{"Cold start 4→k*", 4},
		{"Warm start 16→k*", 16},
	}

	for _, tc := range tests {
		h := newAlgHarness(tc.from)
		stop := make(chan struct{})
		var wg sync.WaitGroup
		runZipfLoad(h, *goroutines, stop, &wg)
		time.Sleep(500 * time.Millisecond)

		t0 := time.Now()
		var trace []s8Point
		ticker := time.NewTicker(100 * time.Millisecond)
		deadline := time.After(30 * time.Second)
		done := false

		for !done {
			select {
			case <-ticker.C:
				cur := h.cache.ShardCount()
				curOps := float64(h.ops.Load())
				elapsed := float64(time.Since(t0).Microseconds()) / 1000.0
				trace = append(trace, s8Point{ElapsedMs: elapsed, Shards: cur, Ops: curOps})

				if len(trace) > 30 && cur != tc.from {
					allSame := true
					for i := len(trace) - 30; i < len(trace); i++ {
						if trace[i].Shards != cur {
							allSame = false
							break
						}
					}
					if allSame {
						done = true
					}
				}
			case <-deadline:
				done = true
			}
		}
		ticker.Stop()

		allTraces = append(allTraces, convergenceTrace{
			Algorithm: "MBR",
			From:      tc.from,
			Trace:     trace,
		})

		fmt.Printf("  %s: %d→%d shards, %d trace points\n",
			tc.desc, tc.from, h.cache.ShardCount(), len(trace))

		close(stop)
		wg.Wait()
		h.stop()
	}

	saveJSON("s8", allTraces)
	fmt.Println()
}

// ══════════════════════════════════════════════════════════════════════════════
// S10 — Cooldown Horizon Sweep (Extended Ablation)
// ══════════════════════════════════════════════════════════════════════════════

type cooldownSweepPoint struct {
	CooldownWindows int     `json:"cooldown_windows"`
	CooldownSec     float64 `json:"cooldown_sec"`
	ShrinkEvents    int     `json:"shrink_events"`
	ExpandEvents    int     `json:"expand_events"`
	FinalShards     int     `json:"final_shards"`
	OscillationFree bool    `json:"oscillation_free"`
}

func runS10() {
	Banner("S10 — Cooldown Horizon Sweep (Cooldown Ablation)")

	const (
		highDur = 20 * time.Second
		lowDur  = 20 * time.Second
		cycles  = 4
	)

	// Match paper Table 4: 0, 2, 4, 8, 12, 20, 60 cooldown windows.
	cooldownValues := []int{0, 2, 4, 8, 12, 20, 60}
	var results []cooldownSweepPoint

	for _, cw := range cooldownValues {
		h := newAlgHarness(4)
		pid := mmis.NewPIDController(mmis.DefaultPIDConfig())
		matrix := mmis.NewFeatureMatrix(120)
		provider := mmis.NewDefaultStatsProvider(h.cache, h.mon, pid)
		h.cache.SetObserver(provider.Observer())
		cfg := mmis.MigratorConfig{
			CheckInterval:       100 * time.Millisecond,
			MaxMigrationTime:    2 * time.Minute,
			PauseOnCPUThreshold: 0.95,
			PauseOnMemThreshold: 0.95,
			TargetLoadPerShard:  targetPerShd,
			TargetMemoryPerShard: targetMemPerShd,
			MinShards:           minShards,
			MaxShards:           maxShards,
		}

		ctx, cancel := context.WithCancel(context.Background())
		decCh := make(chan mmis.DecisionEvent, 32)
		execCh := make(chan mmis.DecisionEvent, 32)
		var decDone, execDone, fwdDone sync.WaitGroup
		var decLog []string

		// Quiet windows proportional to cooldown (at least 1).
		quietW := cw / 2
		if quietW < 1 {
			quietW = 1
		}

		decDone.Add(1)
		go func() {
			defer decDone.Done()
			mmis.RunDecisionLoop(ctx, provider, matrix, decCh,
				mmis.WithInterval(500*time.Millisecond),
				mmis.WithMatrixCapacity(120),
				mmis.WithPID(mmis.DefaultPIDConfig()),
				mmis.WithWeights(mmis.DefaultWeights()),
				mmis.WithCooldownWindows(cw),
				mmis.WithQuietWindows(quietW),
				mmis.WithMigratorConfig(cfg))
		}()

		execDone.Add(1)
		go func() {
			defer execDone.Done()
			mmis.RunMigrationExecutor(ctx, execCh, h.cache, h.mon, provider, cfg)
		}()

		fwdDone.Add(1)
		go func() {
			defer fwdDone.Done()
			for e := range decCh {
				select {
				case execCh <- e:
				case <-ctx.Done():
					return
				default:
				}
				decLog = append(decLog, string(e.Decision))
			}
		}()

		// Oscillating load: HIGH = write-heavy (eviction pressure),
		// LOW = read-heavy (hit rate > 0.80 to clear the shrink gate,
		// leaving cooldown as the sole barrier).
		for cycle := 0; cycle < cycles; cycle++ {
			highStop := make(chan struct{})
			var highWg sync.WaitGroup
			runZipfLoadWithKeyRange(h, *goroutines, 200000, highStop, &highWg)
			time.Sleep(highDur)
			close(highStop)
			highWg.Wait()

			lowStop := make(chan struct{})
			var lowWg sync.WaitGroup
			runReadHeavyLoad(h, *goroutines, 5000, lowStop, &lowWg)
			time.Sleep(lowDur)
			close(lowStop)
			lowWg.Wait()
		}

		cancel()
		decDone.Wait()
		close(decCh)
		fwdDone.Wait()
		// Let executor exit via ctx.Done(); closing execCh first would
		// cause the select in RunMigrationExecutor to spin on zero-value
		// receives from the closed channel competing with ctx.Done().
		execDone.Wait()
		close(execCh)
		h.sample()

		exp, shr := 0, 0
		for _, m := range decLog {
			if strings.Contains(m, "MIGRATE") {
				exp++
			}
			if strings.Contains(m, "SHRINK") {
				shr++
			}
		}

		finalShards := h.cache.ShardCount()
		oscFree := shr == 0
		results = append(results, cooldownSweepPoint{
			CooldownWindows: cw,
			CooldownSec:     float64(cw) * decisionMS.Seconds(),
			ShrinkEvents:    shr,
			ExpandEvents:    exp,
			FinalShards:     finalShards,
			OscillationFree: oscFree,
		})

		fmt.Printf("  cooldown=%2d windows (%.1fs): expands=%d shrinks=%d final=%d oscFree=%v\n",
			cw, float64(cw)*decisionMS.Seconds(), exp, shr, finalShards, oscFree)

		h.stop()
	}

	saveJSON("s10", results)

	fmt.Println()
	TblHdr(R("%10s", "Cooldown"), R("%10s", "Cooldown(s)"),
		R("%8s", "Expands"), R("%8s", "Shrinks"),
		R("%8s", "Final"), R("%10s", "Osc-Free?"))
	for _, r := range results {
		osc := "no ✗"
		if r.OscillationFree {
			osc = "YES ✓"
		}
		TblRow(R("%10d", r.CooldownWindows), R("%10.1f", r.CooldownSec),
			R("%8d", r.ExpandEvents), R("%8d", r.ShrinkEvents),
			R("%8d", r.FinalShards), R("%10s", osc))
	}
	TblEnd("Critical cooldown: smallest value achieving zero shrink events.")
	fmt.Println()
}

var _ = math.MaxFloat64
var _ = atomic.LoadInt64
var _ = context.Background
var _ = fmt.Sprintf
