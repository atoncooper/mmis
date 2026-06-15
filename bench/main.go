// Cache Shard-Count Adaptation Benchmark Suite
// =============================================
//
// Compares 13 shard-count strategies (static + adaptive) under synthetic (Zipf)
// and standard YCSB workloads. All algorithms run within the same Go-based
// cache framework — performance differences are attributable solely to the
// shard-count adaptation policy. No external server required.
//
// Algorithms
// ----------
//   Static(N)      — fixed N shards, no adaptation (baseline, default 16)
//   LF-Redis(4→N)  — Redis dict.c load factor: expand at lf ≥ 1.0,
//                     shrink at lf < 0.1 (HASHTABLE_MIN_FILL)
//   LF-MC(4→N)     — memcached assoc.c: expand at lf > 1.5, never shrinks
//   Naive(4→N)     — watermark auto-scaler: eviction rate + vote hysteresis
//   MBR(4→N)       — 7-dim scorecard (eviction/hit/mem/keys/PID/MRC×2) + PID,
//                     cooldown protection, convergent bounded steps
//   SHARDS(4→N)    — spatial-sampling MRC (Waldspurger 2017): O(K) memory,
//                     approximate miss-ratio curve for shard sizing
//   Cuki(4→N)      — compact online MRC: bounded hash-table reuse-distance
//                     tracking, exact MRC for hot keys
//   DAC(4→N)       — Dynamic Adaptive Climb (Berend et al., arXiv 2025):
//                     two-segment promotion counters
//   MTR(4→N)       — Miss-Tag Resizing (Zhang & Asanović, ISLPED 2002):
//                     ghost-cache predictor, recently-evicted-key tracking
//   ECR(4→N)       — ECR-adapted (Agarwalla et al., JSA 2021):
//                     per-shard access-load, energy-aware sharding
//   Aleph(4→N)     — Aleph-Predictive (Dayan et al., arXiv 2024):
//                     key-growth-rate forecasting, exponential smoothing
//   MC(4→N)        — MRC-guided: miss-ratio threshold gates expand/shrink
//   CHM(4→N)       — ConcurrentHashMap-style: treeify threshold + load factor
//
// Metrics
// -------
//   M1  Oscillation & stability       expand/shrink counts under fluctuating load
//   M2  Memory overhead               per-shard overhead & internal fragmentation
//   M3  Expansion pause               migration wall time & throughput dip
//   M4  Capacity degradation          throughput & latency at 50/80/95/100 % fill
//   M5  Peak/valley memory ratio      memory fluctuation under oscillating load
//   M6  Burst recovery                steady-state throughput after a spike
//   M7  Oscillation immunity          short-period (3s HIGH / 3s LOW, 20 cycles)
//   M8  YCSB workload sensitivity     standard YCSB A–F (LOAD+RUN, field model);
//                                     with --dynamic: phased burst→steady→cooldown
//   M9  Memory limit test             hard memory cap, GC-thrash detection
//   M10 CPU core limit test           GOMAXPROCS constraint, migration pausing
//   M11 Decision interval sweep       varies MBR decision-loop interval
//   M12 Static shard sweep            Static(4,8,16,32,64,128) vs all adaptive
//   M13 Migration stability           throughput CV, tail latency, recovery time
//   M15 Stress migration              rapid successive expansions (4→8→...→128)
//
//   S1  Timeline: expansion path      stepwise shard growth under pressure
//   S2  Timeline: convergence         15-cycle convergence under oscillating load
//   S3  Timeline: burst recovery      throughput timeline after spike
//   S4  Timeline: oscillation immunity short-period immunity timeline
//   S5  Long-running stability        phased burst→steady→cooldown cycles;
//                                     enriched: latency p50/p99/p999, hit rate,
//                                     CPU, expansions/shrinks, oscillation count
//   S6  Burst recovery timeline       post-burst throughput recovery (Fig 7)
//   S7  Convergence time validation     empirical check of Theorem 1 bound (≤6.72 s)
//   S8  Convergence step timeline       100 ms trace of shard count
//   S10 Cooldown horizon sweep          fine-grained ablation (0–20 windows)
//   M16 Parallel scaling sweep          GOMAXPROCS ∈ {1,2,4,8,16} vs Static
//   M17 Lock contention heatmap         static shards × GOMAXPROCS matrix
//
// Quick Start
// -----------
//   # Run all core metrics (1 KB values)
//   go run . --metric=all
//
//   # Single metric with specific value size
//   go run . --metric=m1 --val-size=16384
//
//   # Convergence test — extended M1 cycles
//   go run . --metric=m1 --m1-cycles=16 --val-size=16384
//
//   # Standard YCSB (A–F, LOAD+RUN, 16 KB values)
//   go run . --metric=m8 --workload=ycsb-a --val-size=16384
//
//   # All YCSB workloads sequentially
//   go run . --metric=m8 --workload=ycsb-a --val-size=16384
//   go run . --metric=m8 --workload=ycsb-c --val-size=16384
//
//   # M8 dynamic phased workload (burst→steady→cooldown cycles)
//   go run . --metric=m8 --dynamic --val-size=16384
//
//   # Long-running stability — 1 hour dynamic workload
//   go run . --metric=s5 --s5-dur=1h --val-size=16384
//
//   # S5 with custom phase parameters (extreme burst)
//   go run . --metric=s5 --s5-dur=2h --burst-goroutines=512 \
//       --steady-goroutines=8 --burst-dur=20s --val-size=16384
//
//   # Static sweep with repeats for publication-grade stats
//   go run . --metric=m12 --val-size=16384 --repeats=5
//
//   # Memory limit test
//   go run . --metric=m9 --mem-limit=256 --val-size=16384
//
//   # CPU limit test
//   go run . --metric=m10 --cpu-limit=2 --val-size=16384
//
//   # Custom static baseline
//   go run . --metric=m1 --static-shards=32 --val-size=16384
//
//   # Custom key size and key space
//   go run . --metric=m8 --key-size=128 --key-count=5000000 --val-size=16384
//
// Flags
// -----
//   --val-size           value bytes (default 1024)
//   --goroutines         concurrent workers for workload (default 48)
//   --key-size           key bytes (default 64)
//   --key-count          key space size; 0 = use default (1M)
//   --metric             m1|m2|...|m15|s1|...|s6|all (default "all")
//   --workload           M8 workload: zipf|ycsb-a|ycsb-b|ycsb-c|ycsb-d|ycsb-e|ycsb-f
//   --static-shards      fixed shard count for Static(N) baseline (default 16)
//   --repeats            repeat count for summary stats (default 3)
//   --m1-cycles          M1 oscillation cycles (default 6)
//   --mem-limit          M9 hard memory limit in MB (default 256)
//   --cpu-limit          M10 GOMAXPROCS limit (default 2)
//   --output             output directory for JSON + figures (default "plots")
//
//   --cache-size         max cache entries (default 10M, ~10GB with 1KB values)
//   --goroutines          concurrent workers (default 48)
//   --daemon              PID/status files + graceful shutdown on SIGTERM/SIGINT;
//                         still attached to terminal (use --detach to fully detach)
//   --detach              re-exec in a new session and release the terminal
//                         (implies --daemon).  Safe to close SSH/Xshell after.
//   --gomaxprocs          GOMAXPROCS limit (0 = auto-detect all CPUs)
//   --dynamic             enable dynamic phased workload in M8 (default false)
//   --s5-dur              S5 duration; 0 = skip in --metric=all (e.g. 30m, 1h, 12h)
//   --burst-goroutines   goroutines during BURST phase (default 96)
//   --steady-goroutines  goroutines during STEADY phase (default 24)
//   --burst-duration     BURST phase duration (default 30s)
//   --steady-duration    STEADY phase duration (default 2m)
//
// Background / Detached Mode
//   --detach is the recommended way to run long benchmarks over SSH.  It
//   re-executes the process in a new session, redirects output to run.log,
//   and exits the parent immediately — the terminal is free and the benchmark
//   survives disconnection.
//
//     go run . --metric=all --detach --s5-dur=1h
//
//   Check progress:
//     cat plots/<timestamp>/status.json | jq .
//
//   Follow the log:
//     tail -f plots/<timestamp>/run.log
//
//   Stop gracefully:
//     kill -TERM $(cat plots/<timestamp>/bench.pid)
//
// Output:
//   JSON results → --output/<YYYY-MM-DD_HHMMSS>/
//   Figures       → auto-generated via plot_benchmarks.py after run completes

package main

import (
	"flag"
	"fmt"
	"os"
	"math/rand"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

var (
	valSize      = flag.Int("val-size", 1024, "value bytes")
	goroutines   = flag.Int("goroutines", 48, "concurrent goroutines for workload generation")
	metric       = flag.String("metric", "all", "m1|m2|m3|m4|m5|m6|m7|m8|m9|m10|m11|m12|m13|m15|s1|s2|s3|s4|s5|s6|all")
	m1Cycles     = flag.Int("m1-cycles", 6, "M1 oscillation cycles (default 6, use 16 for convergence test)")
	workload     = flag.String("workload", "zipf", "M8 workload: zipf|ycsb-a|ycsb-b|ycsb-c|ycsb-d|ycsb-e|ycsb-f")
	memLimit     = flag.Int("mem-limit", 256, "M9 hard memory limit in MB")
	cpuLimit     = flag.Int("cpu-limit", 2, "M10 hard CPU core limit via GOMAXPROCS")
	repeats      = flag.Int("repeats", 3, "repeat count for summary statistics on main metrics")
	staticShards = flag.Int("static-shards", 16, "fixed shard count for Static(N) baseline")
	outputDir    = flag.String("output", "plots", "output directory for JSON data and figures")
	s5Dur        = flag.Duration("s5-dur", 0, "S5 long-running duration (e.g. 30m, 1h, 12h; 0 = skip in --metric=all)")
	cacheSize    = flag.Int("cache-size", 10000000, "max cache entries (default 10M, ~10GB with 1KB values)")
	// Dynamic workload flags
	keySize          = flag.Int("key-size", 64, "key length in bytes")
	keyCount         = flag.Int("key-count", 0, "key space size (0 = use default keySpace)")
	burstGoroutines  = flag.Int("burst-goroutines", 96, "goroutines during burst phase")
	steadyGoroutines = flag.Int("steady-goroutines", 24, "goroutines during steady phase")
	burstDuration    = flag.Duration("burst-duration", 30*time.Second, "burst phase duration")
	steadyDuration   = flag.Duration("steady-duration", 2*time.Minute, "steady phase duration")
	dynamicMode      = flag.Bool("dynamic", false, "use dynamic phased workload (S5 auto, M8 opt-in)")
	daemonMode       = flag.Bool("daemon", false, "run in background with PID/status files and graceful shutdown")
	detachFlag       = flag.Bool("detach", false, "detach from terminal (re-exec in new session, parent exits)")
	gomaxprocs       = flag.Int("gomaxprocs", 0, "GOMAXPROCS (0 = use all CPUs)")
	zipfAlphaFlag    = flag.Float64("zipf-alpha", 1.2, "Zipf skew parameter α (default 1.2)")
)

const (
	minShards       = 4
	maxShards       = 1024
	targetPerShd    = 1000
	targetMemPerShd = 50 << 20 // 50 MB per shard
	minPerShardMax  = 1000
	keySpace        = 1000000
	monInterval     = 500 * time.Millisecond
	decisionMS      = 500 * time.Millisecond
)

// zipfA is set from --zipf-alpha in main().
var zipfA float64

// cacheMaxSize is set from the --cache-size flag in main().
var cacheMaxSize int

// keyPool pre-generates keys to avoid fmt.Sprintf on the hot path.
var keyPool []string

func initKeyPool(count, keyLen int) {
	keyPool = make([]string, count)
	for i := 0; i < count; i++ {
		keyPool[i] = genKeySlow(i, keyLen)
	}
}

func genKeySlow(i, ks int) string {
	b := make([]byte, ks)
	s := fmt.Sprintf("%08x", i)
	copy(b, s)
	for j := len(s); j < ks; j++ {
		b[j] = byte('a' + (i+j)%26)
	}
	return string(b)
}

func genKey(i int) string {
	if i >= 0 && i < len(keyPool) {
		return keyPool[i]
	}
	return genKeySlow(i, *keySize)
}

func genVal(rng *rand.Rand) []byte {
	v := make([]byte, *valSize)
	// Fast fill: write 8 bytes at a time using Uint64.
	for i := 0; i+7 < len(v); i += 8 {
		u := rng.Uint64()
		v[i] = byte(u)
		v[i+1] = byte(u >> 8)
		v[i+2] = byte(u >> 16)
		v[i+3] = byte(u >> 24)
		v[i+4] = byte(u >> 32)
		v[i+5] = byte(u >> 40)
		v[i+6] = byte(u >> 48)
		v[i+7] = byte(u >> 56)
	}
	// Tail: fill remaining 0-7 bytes
	for i := len(v) &^ 7; i < len(v); i++ {
		v[i] = byte(rng.Intn(256))
	}
	return v
}
func staticN() int     { return *staticShards }
func staticNm() string  { return fmt.Sprintf("Static(%d)", *staticShards) }
func effectiveKeySpace() int {
	if *keyCount > 0 {
		return *keyCount
	}
	return keySpace
}

func getMem() float64 {
	var m runtime.MemStats; runtime.ReadMemStats(&m)
	return float64(m.Alloc) / (1024 * 1024)
}

func main() {
	flag.Parse()
	cacheMaxSize = *cacheSize
	zipfA = *zipfAlphaFlag

	// CPU affinity: use all available cores unless --gomaxprocs is set.
	if *gomaxprocs > 0 {
		runtime.GOMAXPROCS(*gomaxprocs)
	} else {
		runtime.GOMAXPROCS(runtime.NumCPU())
	}

	// Compute output directory early (needed for --detach before initCollector).
	ts := time.Now().Format("2006-01-02_150405")
	outDir := filepath.Join(*outputDir, ts)

	// --detach implies --daemon (PID file, status file, signal handling).
	if *detachFlag && !*daemonMode {
		*daemonMode = true
	}

	// --detach: re-exec in a new session and exit the parent.
	if *detachFlag {
		os.MkdirAll(outDir, 0755)
		detachProcess(outDir)
		// unreachable
	}

	initKeyPool(effectiveKeySpace(), *keySize)
	initCollector()

	if *daemonMode {
		// Count of run() invocations below — keep in sync when adding metrics.
		const daemonTotalMetrics = 25
		initDaemon(coll.dir, daemonTotalMetrics)
		defer CleanupDaemon()
	}

	fmt.Println(strings.Repeat("#", 90))
	fmt.Println("#  Algorithm Comparison — Comprehensive Metrics")
	fmt.Printf("#  val=%dB  goroutines=%d  cacheSize=%d  staticSh=%d\n", *valSize, *goroutines, cacheMaxSize, *staticShards)
	fmt.Println(strings.Repeat("#", 90))

	run := func(n string, f func()) {
		if *metric == "all" && n == "s5" && *s5Dur == 0 {
			logInfo("=== Skipping S5: --s5-dur not set (use e.g. --s5-dur=30m) ===")
			MarkComplete(n)
			return
		}
		if *metric == n && n == "s5" && *s5Dur == 0 {
			fmt.Fprintln(os.Stderr, "ERROR: --metric=s5 requires --s5-dur (e.g. --s5-dur=30m)")
			os.Exit(1)
		}
		if *metric == "all" && n == "s10" {
			logInfo("=== Skipping S10: long-running (~66 min); use --metric=s10 to run explicitly ===")
			MarkComplete(n)
			return
		}
		if *metric == "all" || *metric == n {
			if IsShuttingDown() {
				logInfo("=== Shutdown requested — skipping remaining metrics ===")
				return
			}
			SetCurrentMetric(n)
			logInfo("=== Starting metric: %s ===", n)
			t0 := time.Now()
			f()
			logInfo("=== Metric %s completed in %s ===", n, time.Since(t0).Round(time.Second))
			MarkComplete(n)
		}
	}
	run("m1", runM1)
	run("m2", runM2)
	run("m3", runM3)
	run("m4", runM4)
	run("m5", runM5)
	run("m6", runM6)
	run("m7", runM7)
	run("m8", runM8)
	run("m9", runM9)
	run("m10", runM10)
	run("m11", runM11)
	run("m12", runM12)
	run("m13", runM13)
	run("m15", runM15)
	run("s1", runS1)
	run("s2", runS2)
	run("s3", runS3)
	run("s4", runS4)
	run("s5", runS5)
	run("s6", runS6)
	run("s7", runS7)
	run("s8", runS8)
	run("s10", runS10)
	run("m16", runM16)
	run("m17", runM17)

	fmt.Println(strings.Repeat("#", 90))
	fmt.Println("#  Done.")
	fmt.Println(strings.Repeat("#", 90))

	runPythonPlots()
}

