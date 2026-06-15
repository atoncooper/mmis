# MMIS — Memory-aware Multi-dimensional In-place Sizing

[![Go Reference](https://pkg.go.dev/badge/github.com/atoncooper/mmis.svg)](https://pkg.go.dev/github.com/atoncooper/mmis)
[![Go Version](https://img.shields.io/badge/go-1.24%2B-00ADD8.svg)](https://go.dev/)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A reference Go implementation of **MMIS**, a multi-dimensional, PID-controlled
shard-resizing algorithm for in-memory key–value caches. MMIS combines a
**7-dimensional feature scorecard** (eviction pressure, hit rate, memory growth,
key growth, PID setpoint deviation, MRC miss ratio, MRC trend) with a
**cooldown-protected migration executor** to provide:

- *Finite-step convergence* under monotone load (Theorem 1 in the paper),
- *Oscillation immunity* — provably zero shrink within cooldown horizon
  (Theorem 2),
- Online MRC estimation via SHARDS (Waldspurger et al., 2017) and a compact
  Cuki collector,
- Drop-in comparison against 12 baselines: Static, LF-Redis, LF-Memcached,
  Naive, SHARDS, Cuki, DAC, MTR, ECR, Aleph, MC, CHM.

> 📖 [中文版 README](README_zh.md)

---

## Repository Layout

```
mmis/
├── mmis/        decision loop, PID, MRC, scorecard, migration executor
├── mcache/      minimal cache core: Cache, shard, LRU/LFU, observer
├── monitor/     CPU/memory/IO/network sampler
├── ds/          Redis-equivalent data structures used by mcache
│   └── {bitmap,hash,hll,json,list,set,stream,vector,zset}/
├── rehash/      incremental, lock-free rehasher
└── bench/       standalone CLI: 13 algorithms × 17 metrics
```

The core algorithm lives in `mmis/`. Everything else is the minimum cache
substrate the algorithm needs to operate on; nothing in this repo depends on a
network server, cluster, or persistence layer.

---

## Installation

```bash
go get github.com/atoncooper/mmis/mmis
```

Requires Go 1.24+. The repo uses **only the Go standard library** — no third-party
runtime dependencies.

---

## Quick Start

```go
package main

import (
    "context"
    "time"

    "github.com/atoncooper/mmis/mcache"
    "github.com/atoncooper/mmis/mmis"
    "github.com/atoncooper/mmis/monitor"
)

func main() {
    // 1. Cache + monitor.
    opts := mcache.NewOptions().WithShards(16).WithMaxSize(1_000_000)
    cache, _ := mcache.New(opts)
    mon := monitor.New(monitor.NewOptions().
        WithInterval(500 * time.Millisecond).
        WithCapacity(120).
        WithCollectors(monitor.NewRuntime(), monitor.NewProc()))
    mon.Start()
    defer mon.Stop()

    // 2. MMIS controller wiring.
    pid := mmis.NewPIDController(mmis.DefaultPIDConfig())
    matrix := mmis.NewFeatureMatrix(120)
    provider := mmis.NewDefaultStatsProvider(cache, mon, pid)
    mrc := mmis.NewMRCCollector(65536)
    cache.SetObserver(mcache.NewMultiObserver(provider.Observer(), mrc))

    // 3. Decision loop + migration executor.
    decCh := make(chan mmis.DecisionEvent, 32)
    execCh := make(chan mmis.DecisionEvent, 32)
    migCfg := mmis.DefaultMigratorConfig()

    ctx, cancel := context.WithCancel(context.Background())
    defer cancel()

    go mmis.RunDecisionLoop(ctx, provider, matrix, decCh,
        mmis.WithInterval(500*time.Millisecond),
        mmis.WithPID(mmis.DefaultPIDConfig()),
        mmis.WithWeights(mmis.DefaultWeights()),
        mmis.WithMigratorConfig(migCfg))
    go mmis.RunMigrationExecutor(ctx, execCh, cache, mon, provider, migCfg)

    // ... your workload here; cache resizes itself online.
}
```

---

## Running the Benchmark

The `bench/` package is a self-contained CLI that compares MMIS against 12
baselines under 17 metrics (M1–M17, plus timeline metrics S1–S10).

```bash
# Run all core metrics (1 KB values)
go run ./bench --metric=all

# Single metric
go run ./bench --metric=m1 --val-size=16384

# Standard YCSB sweep
go run ./bench --metric=m8 --workload=ycsb-c --val-size=16384

# Long-running stability (1 h)
go run ./bench --metric=s5 --s5-dur=1h --val-size=16384

# Detach for SSH-friendly background runs
go run ./bench --metric=all --detach --s5-dur=1h
```

Run `go run ./bench --help` for the full flag list.

Outputs land in `plots/<timestamp>/` as JSON, one file per metric (e.g.
`m1.json`, `s7.json`). The JSON is the canonical, machine-readable result —
each file contains per-algorithm arrays of metric values plus run metadata
(seed, val-size, goroutines, repeats). Figures in the paper are produced from
these JSON files by `plot_benchmarks.py`, which lives in the paper repository
and is **not shipped here**; consume the JSON directly with your own plotter
if you only need the numbers.

---

## Reproducing Paper Experiments

The `--metric` flag takes a **single** value (one of `all`, `m1`–`m17`,
`s1`–`s10`). It does **not** accept comma-separated lists — use a shell loop
or run `--metric=all` to cover everything in one go.

The fastest path to reproduce every figure and table:

```bash
# All M1–M17 + S1–S8 (S5 and S10 are skipped under "all" — see below)
go run ./bench --metric=all --val-size=16384 --repeats=5

# S5 (long-running stability) — must be requested explicitly with a duration
go run ./bench --metric=s5 --s5-dur=1h --val-size=16384

# S10 (cooldown sweep, ~66 min) — also explicit, never auto-run by "all"
go run ./bench --metric=s10 --val-size=16384
```

Per paper item:

| Paper item | Metric | Command |
|---|---|---|
| Theorem 1 — finite-step convergence | S7 | `go run ./bench --metric=s7 --val-size=16384` |
| Theorem 3 — cooldown horizon sufficiency | S10 | `go run ./bench --metric=s10 --val-size=16384` |
| Oscillation table (resize count, shrink count, settle time) | M1, M5, M7 | `for m in m1 m5 m7; do go run ./bench --metric=$m --val-size=16384 --repeats=5; done` |
| Throughput vs. YCSB workloads | M8 | `for w in ycsb-a ycsb-b ycsb-c ycsb-d ycsb-e ycsb-f; do go run ./bench --metric=m8 --workload=$w --repeats=5; done` |
| Decision-interval ablation | M11 | `go run ./bench --metric=m11 --val-size=16384` |
| Latency CDF + p99 tail | M13 | `go run ./bench --metric=m13 --val-size=16384` |
| 1-hour stability trace | S5 | `go run ./bench --metric=s5 --s5-dur=1h --val-size=16384` |
| Timeline trace under phased load | S8 | `go run ./bench --metric=s8 --val-size=16384` |
| Parallel scaling | M16, M17 | `for m in m16 m17; do go run ./bench --metric=$m; done` |

> **Note**: `--metric=all` skips `s5` (no default duration) and `s10`
> (~66 min). Run those two explicitly when you want them.

> **Reproducibility scope**: workloads are seeded with `gid + UnixNano`
> (non-deterministic across runs); use `--repeats=N` (default 5) to get 95% CI
> bands rather than bit-exact reruns. Preload uses a fixed seed (`42`) so the
> initial cache state is identical across runs.

---

## Test

```bash
go test ./mmis/... -race
go test ./mcache/... -race
go vet ./...
```

---

## Citing

If you use MMIS in academic work, please cite:

```bibtex
@article{mmis2026,
  title   = {MMIS: Memory-aware Multi-dimensional In-place Sizing
             for Adaptive Key--Value Caches},
  author  = {Zheng, Jiarui and contributors},
  year    = {2026},
  note    = {Manuscript in preparation.}
}
```

---

## License

MIT — see [LICENSE](LICENSE).

## Acknowledgements

The cache substrate (`mcache/`, `monitor/`, `ds/`, `rehash/`) is excerpted from
the [`atoncooper/mcache`](https://github.com/atoncooper/mcache) project.
Comparison baselines reproduce the algorithms described in the cited works
(SHARDS, DAC, MTR, ECR, Aleph, etc.); see `mmis.tex` references for full
attribution.
