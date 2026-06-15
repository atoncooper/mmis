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

	"github.com/atoncooper/mmis/mmis"
)

// ══════════════════════════════════════════════════════════════════════════════
// P0 Stability Experiments — Timeline Data for Figures 1–9
// ══════════════════════════════════════════════════════════════════════════════
//
// These experiments differ from M1–M15 in that they produce TIME-SERIES data
// rather than summary statistics.  Each experiment samples shard count,
// throughput, and latency at fixed intervals throughout the run, enabling
// publication-quality timeline plots.
//
// Figure 1  — Shard Count Timeline (Oscillation Experiment)
// Figure 2  — P99 Latency Timeline (Rehash Latency)
// Figure 3  — Throughput Stability (variance over time)
// Figure 4  — Resize Frequency Comparison
// Figure 5  — Cooldown Ablation Study
// Figure 6  — Memory Efficiency Timeline
// Figure 7  — Burst Recovery Timeline

// TimelinePoint is a single sample in a time-series experiment.
type TimelinePoint struct {
	ElapsedSec float64 `json:"t"`
	Shards     int     `json:"shards"`
	Ops        float64 `json:"ops"`
	P50        float64 `json:"p50_us"`
	P99        float64 `json:"p99_us"`
	P999       float64 `json:"p999_us"`
	MemMB      float64 `json:"mem_mb"`
	Keys       int     `json:"keys"`
}

// TimelineResult holds the complete time-series for one algorithm run.
type TimelineResult struct {
	Algorithm        string          `json:"algorithm"`
	Series           []TimelinePoint `json:"series"`
	Expansions       int             `json:"expansions"`
	Shrinks          int             `json:"shrinks"`
	FinalShards      int             `json:"final_shards"`
	OscillationIndex float64         `json:"oscillation_index"`
}

// ══════════════════════════════════════════════════════════════════════════════
// S1 — Oscillation Timeline (Figure 1 + Figure 7)
// ══════════════════════════════════════════════════════════════════════════════
//
// 3 cycles of 120s HIGH / 120s LOW.  Samples every 1s.
// Demonstrates that Redis/Naive oscillate while MBR converges monotonically.

func runS1() {
	Banner("S1 — Oscillation Timeline (120s HIGH / 120s LOW × 3 cycles)")

	const (
		highDur   = 120 * time.Second
		lowDur    = 120 * time.Second
		cycles    = 3
		sampleInterval = 1 * time.Second
	)

	algorithms := []struct {
		name string
		f    func(*algHarness) interface{ Run(context.Context, chan<- string) }
	}{
		{"LF-Redis", func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return newRedisLF(h) }},
		{"Naive", func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return &naiveAlg{h: h, lastTime: time.Now()} }},
		{"CooldownOnly", func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return &cooldownOnlyAlg{h: h} }},
		{"MBR", func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return &mbrAlg{h: h} }},
		{"SHARDS", func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return newShardsAlg(h) }},
	}

	var allResults []TimelineResult
	var mu sync.Mutex
	var wgAll sync.WaitGroup

	for _, alg := range algorithms {
		wgAll.Add(1)
		go func(name string, factory func(*algHarness) interface{ Run(context.Context, chan<- string) }) {
			defer wgAll.Done()

			h := newAlgHarness(4)
			defer h.stop()
			alg := factory(h)

			ctx, cancel := context.WithCancel(context.Background())
			decCh := make(chan string, 64)
			algDone := make(chan struct{})
			go func() { defer close(algDone); alg.Run(ctx, decCh) }()
			go func() { for range decCh {} }()

			var series []TimelinePoint
			var expCount, shrCount int64
			t0 := time.Now()

			// Sampler goroutine
			samplerStop := make(chan struct{})
			go func() {
				ticker := time.NewTicker(sampleInterval)
				defer ticker.Stop()
				for {
					select {
					case <-ticker.C:
						h.sample()
						prev := h.ops.Load()
						time.Sleep(50 * time.Millisecond)
						ops := float64(h.ops.Load()-prev) / 0.05
						p50, p99, p999, _ := h.latStats()
						mem := getMem()
						series = append(series, TimelinePoint{
							ElapsedSec: time.Since(t0).Seconds(),
							Shards:     h.cache.ShardCount(),
							Ops:        ops,
							P50:        p50,
							P99:        p99,
							P999:       p999,
							MemMB:      mem,
							Keys:       h.cache.Len(),
						})
					case <-samplerStop:
						return
					}
				}
			}()

			// Decode log for expansion/shrink counting
			go func() {
				for m := range decCh {
					if strings.Contains(m, "EXPAND") || strings.Contains(m, "MIGRATE") {
						atomic.AddInt64(&expCount, 1)
					}
					if strings.Contains(m, "SHRINK") {
						atomic.AddInt64(&shrCount, 1)
					}
				}
			}()

			// Run HIGH/LOW cycles
			for cycle := 0; cycle < cycles; cycle++ {
				highStop := make(chan struct{})
				var highWg sync.WaitGroup
				runZipfLoadWithKeyRange(h, *goroutines, 200000, highStop, &highWg)
				fmt.Printf("  [%s] cycle %d/%d HIGH (keys=%d)\n", name, cycle+1, cycles, 200000)
				select {
				case <-time.After(highDur):
				case <-ctx.Done():
				}
				close(highStop)
				highWg.Wait()

				if cycle < cycles-1 {
					lowStop := make(chan struct{})
					var lowWg sync.WaitGroup
					runZipfLoadWithKeyRange(h, *goroutines, 5000, lowStop, &lowWg)
					fmt.Printf("  [%s] cycle %d/%d LOW  (keys=%d)\n", name, cycle+1, cycles, 5000)
					select {
					case <-time.After(lowDur):
					case <-ctx.Done():
					}
					close(lowStop)
					lowWg.Wait()
				}
			}

			close(samplerStop)
			cancel()
			<-algDone
			close(decCh)
			h.sample()
			// Compute Oscillation Index from shard timeline
			shardSeries := make([]int, len(series))
			for i, p := range series { shardSeries[i] = p.Shards }
			oi := OscillationIndex(shardSeries)

			mu.Lock()
			allResults = append(allResults, TimelineResult{
				Algorithm:        name,
				Series:      series,
				Expansions:  int(atomic.LoadInt64(&expCount)),
				Shrinks:     int(atomic.LoadInt64(&shrCount)),
				FinalShards:      h.cache.ShardCount(),
				OscillationIndex: oi,
			})
			mu.Unlock()

			fmt.Printf("  %s] done: OI=%.3f expansions=%d shrinks=%d finalSh=%d samples=%d\n",
				name, oi, atomic.LoadInt64(&expCount), atomic.LoadInt64(&shrCount),
				h.cache.ShardCount(), len(series))
		}(alg.name, alg.f)
	}

	wgAll.Wait()
	saveJSON("s1_oscillation_timeline", allResults)

	// Summary table
	fmt.Println()
	TblHdr(R("%-14s", "Algorithm"), R("%10s", "Expansions"),
		R("%8s", "Shrinks"), R("%8s", "FinalSh"), R("%8s", "OI"), "Oscillation?")
	for _, r := range allResults {
		osc := "YES ✗"
		if r.Shrinks == 0 {
			osc = "NO ✓"
		}
		TblRow(R("%-14s", r.Algorithm), R("%10d", r.Expansions),
			R("%8d", r.Shrinks), R("%8d", r.FinalShards),
			R("%8.3f", r.OscillationIndex), osc)
	}
	TblEnd("MBR + SHARDS: zero shrinks = no oscillation. Redis/Naive: repeated expand→shrink cycles.")
	fmt.Println()
}

// ══════════════════════════════════════════════════════════════════════════════
// S2 — Rehash Latency Timeline (Figure 2)
// ══════════════════════════════════════════════════════════════════════════════
//
// Measures P50/P99/P999 latency before, during, and after a single migration.
// Samples at 10ms intervals during the critical rehash window.

func runS2() {
	Banner("S2 — Rehash Latency Timeline (P50/P99/P999 during migration)")

	type latPoint struct {
		ElapsedMs float64 `json:"t_ms"`
		Phase     string  `json:"phase"` // "before", "during", "after"
		P50       float64 `json:"p50_us"`
		P99       float64 `json:"p99_us"`
		P999      float64 `json:"p999_us"`
		Ops       float64 `json:"ops"`
	}

	transitions := []struct{ from, to int }{ {4, 8}, {4, 64} }

	for _, tr := range transitions {
		fmt.Printf("  Migration %d→%d:\n", tr.from, tr.to)

		h := newAlgHarness(tr.from)
		defer h.stop()

		stop := make(chan struct{})
		var wg sync.WaitGroup
		runZipfLoad(h, *goroutines, stop, &wg)

		// Phase 1: Before migration (3s baseline)
		time.Sleep(3 * time.Second)
		h.clearLat()
		prevOps := h.ops.Load()
		time.Sleep(2 * time.Second)
		p50b, p99b, p999b, _ := h.latStats()
		beforeOps := float64(h.ops.Load()-prevOps) / 2.0

		// Phase 2: During migration — sample at 10ms intervals
		h.clearLat()
		var duringPoints []latPoint
		prevOps = h.ops.Load()
		t0 := time.Now()

		h.doResize(tr.to)
		for h.cache.IsRehashing() {
			time.Sleep(10 * time.Millisecond)
			elapsed := time.Since(t0)
			if elapsed > 30*time.Second {
				break
			}
			p50, p99, p999, _ := h.latStats()
			curOps := h.ops.Load()
			opsRate := float64(curOps-prevOps) / 0.01
			prevOps = curOps
			duringPoints = append(duringPoints, latPoint{
				ElapsedMs: float64(elapsed.Microseconds()) / 1000,
				Phase:     "during",
				P50:       p50,
				P99:       p99,
				P999:      p999,
				Ops:       opsRate,
			})
			h.clearLat()
		}
		wallMs := float64(time.Since(t0).Microseconds()) / 1000

		// Phase 3: After migration (3s recovery)
		h.clearLat()
		prevOps = h.ops.Load()
		time.Sleep(3 * time.Second)
		p50a, p99a, p999a, _ := h.latStats()
		afterOps := float64(h.ops.Load()-prevOps) / 3.0

		close(stop)
		wg.Wait()

		fmt.Printf("    wall=%.0fms  before: p50=%.0f p99=%.0f p999=%.0f  after: p50=%.0f p99=%.0f p999=%.0f\n",
			wallMs, p50b, p99b, p999b, p50a, p99a, p999a)
		fmt.Printf("    samples during migration: %d\n", len(duringPoints))

		allPoints := []latPoint{
			{0, "before", p50b, p99b, p999b, beforeOps},
		}
		allPoints = append(allPoints, duringPoints...)
		allPoints = append(allPoints, latPoint{wallMs + 3000, "after", p50a, p99a, p999a, afterOps})

		label := fmt.Sprintf("s2_latency_%d_%d", tr.from, tr.to)
		saveJSON(label, allPoints)
	}

	fmt.Println("\n  Latency Stability Score:")
	fmt.Println("  ┌──────────────────────────────────────────────────────┐")
	fmt.Println("  │ P99 during / P99 before  < 3×  → acceptable        │")
	fmt.Println("  │ Wall time < 500ms             → non-disruptive     │")
	fmt.Println("  │ P999 during / P999 before < 5× → safe              │")
	fmt.Println("  └──────────────────────────────────────────────────────┘")
	fmt.Println()
}

// ══════════════════════════════════════════════════════════════════════════════
// S3 — Throughput Stability (Figure 3)
// ══════════════════════════════════════════════════════════════════════════════
//
// Long steady-state run sampling throughput every 1s for 5 minutes.
// Computes per-algorithm CV (coefficient of variation) to quantify stability.

func runS3() {
	Banner("S3 — Throughput Stability (CV over 5-minute steady run)")

	const (
		runDur         = 5 * time.Minute
		sampleInterval = 1 * time.Second
	)

	algorithms := []struct {
		name string
		f    func(*algHarness) interface{ Run(context.Context, chan<- string) }
	}{
		{"Static(4)", func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return &staticAlg{h} }},
		{"LF-Redis", func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return newRedisLF(h) }},
		{"Naive", func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return &naiveAlg{h: h, lastTime: time.Now()} }},
		{"CooldownOnly", func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return &cooldownOnlyAlg{h: h} }},
		{"MBR", func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return &mbrAlg{h: h} }},
	}

	type tpResult struct {
		Algorithm string    `json:"algorithm"`
		MeanOps   float64   `json:"mean_ops"`
		StdOps    float64   `json:"std_ops"`
		CV        float64   `json:"cv"`
		MinOps    float64   `json:"min_ops"`
		MaxOps    float64   `json:"max_ops"`
		Series    []float64 `json:"throughput_series"`
		ShardSeries []int   `json:"shard_series"`
		FinalShards int     `json:"final_shards"`
	}

	var all []tpResult
	var mu sync.Mutex
	var wgAll sync.WaitGroup

	for _, alg := range algorithms {
		wgAll.Add(1)
		go func(name string, factory func(*algHarness) interface{ Run(context.Context, chan<- string) }) {
			defer wgAll.Done()

			h := newAlgHarness(4)
			defer h.stop()
			a := factory(h)

			ctx, cancel := context.WithCancel(context.Background())
			decCh := make(chan string, 64)
			algDone := make(chan struct{})
			go func() { defer close(algDone); a.Run(ctx, decCh) }()
			go func() { for range decCh {} }()

			stop := make(chan struct{})
			var wg sync.WaitGroup
			runZipfLoad(h, *goroutines, stop, &wg)

			time.Sleep(10 * time.Second) // warmup
			runtime.GC()

			var tps []float64
			var shs []int
			prevOps := h.ops.Load()

			ticker := time.NewTicker(sampleInterval)
			defer ticker.Stop()
			deadline := time.After(runDur)

		loop:
			for {
				select {
				case <-ticker.C:
					curOps := h.ops.Load()
					ops := float64(curOps-prevOps) / sampleInterval.Seconds()
					prevOps = curOps
					tps = append(tps, ops)
					shs = append(shs, h.cache.ShardCount())
				case <-deadline:
					break loop
				}
			}

			cancel()
			<-algDone
			close(stop)
			wg.Wait()
			close(decCh)
			h.sample()

			// Compute statistics
			var sum, sumSq, minO, maxO float64
			minO = math.MaxFloat64
			for _, v := range tps {
				sum += v
				sumSq += v * v
				if v < minO {
					minO = v
				}
				if v > maxO {
					maxO = v
				}
			}
			n := float64(len(tps))
			mean := sum / n
			std := math.Sqrt(sumSq/n - mean*mean)
			cv := 0.0
			if mean > 0 {
				cv = std / mean
			}

			mu.Lock()
			all = append(all, tpResult{
				Algorithm:        name,
				MeanOps:     mean,
				StdOps:      std,
				CV:          cv,
				MinOps:      minO,
				MaxOps:      maxO,
				Series:      tps,
				ShardSeries: shs,
				FinalShards:      h.cache.ShardCount(),
				
			})
			mu.Unlock()

			fmt.Printf("  [%s] mean=%.0f/s  cv=%.4f  min=%.0f  max=%.0f  shards=%d\n",
				name, mean, cv, minO, maxO, h.cache.ShardCount())
		}(alg.name, alg.f)
	}

	wgAll.Wait()
	saveJSON("s3_throughput_stability", all)

	fmt.Println()
	TblHdr(R("%-14s", "Algorithm"), R("%10s", "Mean/s"), R("%8s", "CV"),
		R("%8s", "Min/s"), R("%8s", "Max/s"), "Stability")
	for _, r := range all {
		stable := "STABLE ✓"
		if r.CV > 0.15 {
			stable = "jittery ✗"
		}
		TblRow(R("%-14s", r.Algorithm), R("%10.0f", r.MeanOps),
			R("%8.4f", r.CV), R("%8.0f", r.MinOps),
			R("%8.0f", r.MaxOps), stable)
	}
	TblEnd("CV = σ/μ.  Lower is more stable.  MBR should have lowest CV.")
	fmt.Println()
}

// ══════════════════════════════════════════════════════════════════════════════
// S4 — Decision-Interval Ablation (Figure 5)
// ══════════════════════════════════════════════════════════════════════════════
//
// Varies the actual MBR decision-loop interval and measures oscillation count.
// This is a real runtime knob, unlike the internal scorecard cooldown constant.

func runS4() {
	Banner("S4 — Decision-Interval Ablation")

	intervals := []int{100, 200, 500, 1000, 2000}
	type ablationPoint struct {
		IntervalMS  int     `json:"interval_ms"`
		IntervalSec float64 `json:"interval_sec"`
		Expansions  int     `json:"expansions"`
		Shrinks     int     `json:"shrinks"`
		Oscillation bool    `json:"oscillation"`
		FinalShards int     `json:"final_shards"`
	}
	var results []ablationPoint

	for _, ms := range intervals {
		interval := time.Duration(ms) * time.Millisecond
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
		var log []string

		decDone.Add(1)
		go func() {
			defer decDone.Done()
			mmis.RunDecisionLoop(ctx, provider, matrix, decCh,
				mmis.WithInterval(interval), mmis.WithMatrixCapacity(120),
				mmis.WithPID(mmis.DefaultPIDConfig()), mmis.WithWeights(mmis.DefaultWeights()),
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
				log = append(log, fmt.Sprintf("MBR %s", e.Decision))
			}
		}()

		for cycle := 0; cycle < 4; cycle++ {
			highStop := make(chan struct{})
			var highWg sync.WaitGroup
			runZipfLoadWithKeyRange(h, *goroutines, 200000, highStop, &highWg)
			time.Sleep(20 * time.Second)
			close(highStop)
			highWg.Wait()

			lowStop := make(chan struct{})
			var lowWg sync.WaitGroup
			runZipfLoadWithKeyRange(h, *goroutines, 5000, lowStop, &lowWg)
			time.Sleep(20 * time.Second)
			close(lowStop)
			lowWg.Wait()
		}

		cancel()
		decDone.Wait()
		close(decCh)
		fwdDone.Wait()
		execDone.Wait()
		close(execCh)
		h.sample()

		exp, shr := 0, 0
		for _, m := range log {
			if strings.Contains(m, "MIGRATE") {
				exp++
			}
			if strings.Contains(m, "SHRINK") {
				shr++
			}
		}

		osc := shr > 0
		results = append(results, ablationPoint{
			IntervalMS:  ms,
			IntervalSec: interval.Seconds(),
			Expansions:  exp,
			Shrinks:     shr,
			Oscillation: osc,
			FinalShards: h.cache.ShardCount(),
		})

		fmt.Printf("  interval=%4dms (%.1fs): exp=%d shr=%d osc=%v\n",
			ms, interval.Seconds(), exp, shr, osc)
		h.stop()
	}

	saveJSON("s4_interval_ablation", results)

	fmt.Println()
	fmt.Println("  Decision-Interval Ablation Results:")
	fmt.Println("  ┌────────────────────────────────────────────────────────────┐")
	fmt.Println("  │ Interval │ Expansions │ Shrinks │ Oscillation?           │")
	for _, r := range results {
		mark := "NO ✓"
		if r.Oscillation {
			mark = "YES ✗"
		}
		fmt.Printf("  │ %5d    │ %7d    │ %4d    │ %-20s │\n",
			r.IntervalMS, r.Expansions, r.Shrinks, mark)
	}
	fmt.Println("  └────────────────────────────────────────────────────────────┘")
	fmt.Println("  Key: This varies the actual runtime interval of the MBR decision loop.")
	fmt.Println("       It does not claim to vary the internal scorecard cooldown constant.")
	fmt.Println()
}

// ══════════════════════════════════════════════════════════════════════════════
// S5 — Long-Running Stability with Dynamic Workload
// ══════════════════════════════════════════════════════════════════════════════
//
// Runs MBR under a phased workload: WARMUP → BURST → STEADY → COOLDOWN (cycle).
// Samples every 30s with comprehensive metrics:
//   - Throughput (ops/s) & latency (p50/p99/p999)
//   - Hit rate & eviction pressure
//   - Shard count, expansions, shrinks, oscillation count
//   - Memory, CPU, rehash status
//   - Active phase name
//
// The goal is to detect oscillation, resource drift, and latency degradation
// under sustained fluctuating load.

func runS5() {
	runDur := *s5Dur
	if runDur == 0 {
		runDur = 30 * time.Minute
	}
	const sampleInterval = 30 * time.Second

	Banner(fmt.Sprintf("S5 — Dynamic Stability (%v, phases: burst→steady→cooldown)", runDur))

	h := newAlgHarness(4)
	defer h.stop()

	alg := &mbrAlg{h: h}
	ctx, cancel := context.WithCancel(context.Background())
	decCh := make(chan string, 256)
	algDone := make(chan struct{})

	// Start algorithm — WRITER closes algDone when ctx is cancelled.
	go func() {
		defer close(algDone)
		alg.Run(ctx, decCh)
	}()

	// Collect decision events for oscillation analysis.
	var decLog []string
	var decMu sync.Mutex
	go func() {
		for m := range decCh {
			decMu.Lock()
			decLog = append(decLog, m)
			decMu.Unlock()
		}
	}()

	phases := DefaultDynamicPhases()
	dw := NewDynamicWorkload(h, phases)
	runCtx, runCancel := context.WithTimeout(context.Background(), runDur)
	defer runCancel()

	go dw.Run(runCtx)
	time.Sleep(10 * time.Second) // warmup
	dw.ResetStats()
	h.clearLat()
	runDur -= 10 * time.Second
	if runDur < 0 {
		runDur = 0
	}

	type samplePt struct {
		ElapsedMin  float64 `json:"t_min"`
		Phase       string  `json:"phase"`
		Shards      int     `json:"shards"`
		Keys        int     `json:"keys"`
		MemMB       float64 `json:"mem_mb"`
		Ops         float64 `json:"ops"`
		HitRate     float64 `json:"hit_rate"`
		P50us       float64 `json:"p50_us"`
		P99us       float64 `json:"p99_us"`
		P999us      float64 `json:"p999_us"`
		CPUPct      float64 `json:"cpu_pct"`
		Expansions  int     `json:"expansions"`
		Shrinks     int     `json:"shrinks"`
		Rehash      bool    `json:"rehash_active"`
	}
	var points []samplePt

	t0 := time.Now()
	ticker := time.NewTicker(sampleInterval)
	defer ticker.Stop()
	deadline := time.After(runDur)
	prevOps := h.ops.Load()
	prevExp, prevShr := 0, 0
	var prevShardCount int
	oscillationCount := 0

loop:
	for {
		select {
		case <-ticker.C:
			h.sample()
			curOps := h.ops.Load()
			ops := float64(curOps-prevOps) / sampleInterval.Seconds()
			prevOps = curOps
			phase := dw.CurrentPhase()

			// Latency from this window, then clear for next.
			p50, p99, p999, _ := h.latStats()
			h.clearLat()

			// Hit rate from dynamic workload.
			hitRate := dw.HitRate()

			// CPU from monitor.
			var cpuPct float64
			if snap, ok := h.mon.Latest(); ok && snap.CPU != nil {
				cpuPct = snap.CPU.UsagePercent
			}

			// Expansions / shrinks from decision log.
			decMu.Lock()
			expCount, shrCount := 0, 0
			for _, m := range decLog {
				if strings.Contains(m, "EXPAND") || strings.Contains(m, "MIGRATE") {
					expCount++
				}
				if strings.Contains(m, "SHRINK") {
					shrCount++
				}
			}
			decLog = decLog[:0]
			decMu.Unlock()
			prevExp += expCount
			prevShr += shrCount
			deltaExp, deltaShr := expCount, shrCount

			// Oscillation detection: direction change in shard count.
			curShards := h.cache.ShardCount()
			if prevShardCount != 0 && curShards != prevShardCount {
				oscillationCount++
			}
			prevShardCount = curShards

			rehashActive := h.cache.IsRehashing()

			points = append(points, samplePt{
				ElapsedMin: time.Since(t0).Minutes(),
				Phase:      phase,
				Shards:     curShards,
				Keys:       h.cache.Len(),
				MemMB:      getMem(),
				Ops:        ops,
				HitRate:    hitRate,
				P50us:      p50,
				P99us:      p99,
				P999us:     p999,
				CPUPct:     cpuPct,
				Expansions: deltaExp,
				Shrinks:    deltaShr,
				Rehash:     rehashActive,
			})
			fmt.Printf("  t=%.0fmin  phase=%-8s  shards=%d  ops=%.0f/s  hit=%.1f%%  p50=%.0fus  p99=%.0fus  cpu=%.0f%%  exp=%d shr=%d osc=%d  mem=%.0fMB\n",
				time.Since(t0).Minutes(), phase, curShards, ops,
				hitRate*100, p50, p99, cpuPct,
				deltaExp, deltaShr, oscillationCount, getMem())
		case <-deadline:
			break loop
		}
	}

	// Final summary.
	decMu.Lock()
	totalExp, totalShr := 0, 0
	for _, m := range decLog {
		if strings.Contains(m, "EXPAND") || strings.Contains(m, "MIGRATE") {
			totalExp++
		}
		if strings.Contains(m, "SHRINK") {
			totalShr++
		}
	}
	decMu.Unlock()

	runCancel()
	cancel()
	<-algDone
	close(decCh)

	saveJSON("s5_long_running", points)
	fmt.Printf("\n  ═══════════════════════════════════════════════════════════════\n")
	fmt.Printf("  S5 Summary  |  %d samples over %.0f minutes\n", len(points), time.Since(t0).Minutes())
	fmt.Printf("  Total expansions: %d  |  Total shrinks: %d  |  Oscillations: %d\n",
		prevExp+totalExp, prevShr+totalShr, oscillationCount)
	if oscillationCount <= 2 {
		fmt.Println("  Verdict: STABLE — minimal shard oscillation, algorithm converges.")
	} else if oscillationCount <= 6 {
		fmt.Println("  Verdict: MODERATE — acceptable adaptation to phase changes.")
	} else {
		fmt.Println("  Verdict: OSCILLATING — excessive resizing, consider tuning cooldown.")
	}
	fmt.Printf("  ═══════════════════════════════════════════════════════════════\n\n")
}

// ══════════════════════════════════════════════════════════════════════════════
// S6 — Burst Recovery Timeline (Figure 7)
// ══════════════════════════════════════════════════════════════════════════════
//
// Steady load → sudden 10× burst → measure recovery time and throughput dip.

func runS6() {
	Banner("S6 — Burst Recovery Timeline (10× sudden burst)")

	const (
		baselineDur = 30 * time.Second
		burstDur    = 10 * time.Second
		recoveryDur = 60 * time.Second
	)

	algorithms := []struct {
		name string
		f    func(*algHarness) interface{ Run(context.Context, chan<- string) }
	}{
		{"Static(4)", func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return &staticAlg{h} }},
		{"Naive", func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return &naiveAlg{h: h, lastTime: time.Now()} }},
		{"CooldownOnly", func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return &cooldownOnlyAlg{h: h} }},
		{"MBR", func(h *algHarness) interface{ Run(context.Context, chan<- string) } { return &mbrAlg{h: h} }},
	}

	type burstPoint struct {
		Algorithm string             `json:"algorithm"`
		Baseline  float64            `json:"baseline_ops"`
		BurstMin  float64            `json:"burst_min_ops"`
		RecoverySec float64          `json:"recovery_sec"`
		Timeline  []TimelinePoint    `json:"timeline"`
	}

	var all []burstPoint
	var mu sync.Mutex
	var wgAll sync.WaitGroup

	for _, alg := range algorithms {
		wgAll.Add(1)
		go func(name string, factory func(*algHarness) interface{ Run(context.Context, chan<- string) }) {
			defer wgAll.Done()

			h := newAlgHarness(4)
			defer h.stop()
			a := factory(h)

			ctx, cancel := context.WithCancel(context.Background())
			decCh := make(chan string, 64)
			algDone := make(chan struct{})
			go func() { defer close(algDone); a.Run(ctx, decCh) }()
			go func() { for range decCh {} }()

			var timeline []TimelinePoint
			t0 := time.Now()
			prevOps := h.ops.Load()

			// Baseline
			stop := make(chan struct{})
			var wg sync.WaitGroup
			runZipfLoad(h, *goroutines, stop, &wg)

			// Sample baseline
			go func() {
				ticker := time.NewTicker(500 * time.Millisecond)
				defer ticker.Stop()
				deadline := time.After(baselineDur + burstDur + recoveryDur)
				for {
					select {
					case <-ticker.C:
						h.sample()
						curOps := h.ops.Load()
						ops := float64(curOps-prevOps) / 0.5
						prevOps = curOps
						timeline = append(timeline, TimelinePoint{
							ElapsedSec: time.Since(t0).Seconds(),
							Shards:     h.cache.ShardCount(),
							Ops:        ops,
						})
					case <-deadline:
						return
					}
				}
			}()

			time.Sleep(baselineDur)

			// Burst: add 72 goroutines → 80 total (10× baseline)
			burstStop := make(chan struct{})
			var burstWg sync.WaitGroup
			runZipfLoad(h, 72, burstStop, &burstWg)
			time.Sleep(burstDur)
			close(burstStop)
			burstWg.Wait()

			// Measure recovery
			recoveryStart := time.Now()
			baselineOps := float64(0)
			if len(timeline) > 0 {
				var sum float64
				for _, p := range timeline {
					if p.ElapsedSec < baselineDur.Seconds() {
						sum += p.Ops
					}
				}
				n := 0.0
				for _, p := range timeline {
					if p.ElapsedSec < baselineDur.Seconds() {
						n++
					}
				}
				if n > 0 {
					baselineOps = sum / n
				}
			}

			recovered := false
			var recoverySec float64
			for !recovered {
				time.Sleep(200 * time.Millisecond)
				h.sample()
				curOps := h.ops.Load()
				rate := float64(curOps-prevOps) / 0.2
				prevOps = curOps
				elapsed := time.Since(recoveryStart).Seconds()
				if rate >= baselineOps*0.95 || elapsed > recoveryDur.Seconds() {
					recoverySec = elapsed
					recovered = true
				}
			}

			cancel()
			<-algDone
			close(stop)
			wg.Wait()
			close(decCh)
			h.sample()

			mu.Lock()
			all = append(all, burstPoint{
				Algorithm:        name,
				Baseline:    baselineOps,
				RecoverySec: recoverySec,
				Timeline:    timeline,
			})
			mu.Unlock()

			fmt.Printf("  [%s] baseline=%.0f/s  recovery=%.1fs  shards=%d\n",
				name, baselineOps, recoverySec, h.cache.ShardCount())
		}(alg.name, alg.f)
	}

	wgAll.Wait()
	saveJSON("s6_burst_recovery", all)

	fmt.Println()
	TblHdr(R("%-14s", "Algorithm"), R("%10s", "Baseline/s"),
		R("%10s", "Recovery"), "Verdict")
	for _, r := range all {
		v := "fast ✓"
		if r.RecoverySec > 5 {
			v = "slow ✗"
		}
		TblRow(R("%-14s", r.Algorithm), R("%10.0f", r.Baseline),
			R("%9.1fs", r.RecoverySec), v)
	}
	TblEnd("MBR expands during burst → higher post-burst capacity → faster recovery.")
	fmt.Println()
}
