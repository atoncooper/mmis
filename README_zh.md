# MMIS — 多维度内存感知原地伸缩算法

[![Go Reference](https://pkg.go.dev/badge/github.com/atoncooper/mmis.svg)](https://pkg.go.dev/github.com/atoncooper/mmis)
[![Go Version](https://img.shields.io/badge/go-1.24%2B-00ADD8.svg)](https://go.dev/)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**MMIS**(Memory-aware Multi-dimensional In-place Sizing)是一种面向内存型
键值缓存的多维度、PID 控制的分片伸缩算法的 Go 参考实现。MMIS 通过
**七维特征评分卡**(驱逐压力、命中率、内存增长、键增长、PID 设定点偏差、
MRC 缺失率、MRC 趋势)结合**冷却保护的迁移执行器**,提供:

- 单调负载下的*有限步收敛*(论文定理 1);
- *振荡免疫*——冷却窗口内可证明零收缩(定理 2);
- 基于 SHARDS(Waldspurger 等,2017)与紧凑 Cuki 收集器的在线 MRC 估计;
- 12 种基线对比即插即用:Static、LF-Redis、LF-Memcached、Naive、SHARDS、
  Cuki、DAC、MTR、ECR、Aleph、MC、CHM。

> 📖 [English README](README.md)

---

## 仓库结构

```
mmis/
├── mmis/        决策回路、PID、MRC、评分卡、迁移执行器
├── mcache/      最小缓存核心:Cache、shard、LRU/LFU、observer
├── monitor/     CPU / 内存 / IO / 网络采样器
├── ds/          mcache 所需的 Redis 等价数据结构
│   └── {bitmap,hash,hll,json,list,set,stream,vector,zset}/
├── rehash/      增量、无锁 rehasher
└── bench/       独立 CLI:13 算法 × 17 指标
```

核心算法位于 `mmis/`;其余目录是算法运行所需的最小缓存底座。本仓库不依赖
任何网络服务器、集群或持久化层。

---

## 安装

```bash
go get github.com/atoncooper/mmis/mmis
```

需要 Go 1.24+。**仅依赖 Go 标准库**,零第三方运行时依赖。

---

## 快速上手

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
    // 1. 缓存 + 监控
    opts := mcache.NewOptions().WithShards(16).WithMaxSize(1_000_000)
    cache, _ := mcache.New(opts)
    mon := monitor.New(monitor.NewOptions().
        WithInterval(500 * time.Millisecond).
        WithCapacity(120).
        WithCollectors(monitor.NewRuntime(), monitor.NewProc()))
    mon.Start()
    defer mon.Stop()

    // 2. MMIS 控制器装配
    pid := mmis.NewPIDController(mmis.DefaultPIDConfig())
    matrix := mmis.NewFeatureMatrix(120)
    provider := mmis.NewDefaultStatsProvider(cache, mon, pid)
    mrc := mmis.NewMRCCollector(65536)
    cache.SetObserver(mcache.NewMultiObserver(provider.Observer(), mrc))

    // 3. 决策回路 + 迁移执行器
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

    // ... 在此运行你的工作负载,缓存会自动在线伸缩
}
```

---

## 基准测试

`bench/` 是一个自包含 CLI,在 17 项指标(M1–M17 与时序指标 S1–S10)下,将
MMIS 与 12 种基线作对比。

```bash
# 运行全部核心指标(1 KB value)
go run ./bench --metric=all

# 单个指标
go run ./bench --metric=m1 --val-size=16384

# 标准 YCSB
go run ./bench --metric=m8 --workload=ycsb-c --val-size=16384

# 长稳定性(1 小时)
go run ./bench --metric=s5 --s5-dur=1h --val-size=16384

# 后台模式(SSH 友好,可断开终端)
go run ./bench --metric=all --detach --s5-dur=1h
```

完整参数:`go run ./bench --help`。

输出位于 `plots/<时间戳>/`,以 JSON 形式存储,每个指标一个文件(如
`m1.json`、`s7.json`)。JSON 是机器可读的标准结果,文件中包含各算法的指标
数组和运行元信息(seed、val-size、goroutines、repeats)。论文中的图由
`plot_benchmarks.py` 基于这些 JSON 生成,该脚本保留在论文仓库,**不随本
仓库分发**;如果只关心数值结果,可直接消费 JSON。

---

## 复现论文实验

`--metric` 仅接受**单个**值(`all`、`m1`–`m17`、`s1`–`s10` 之一),
**不支持**逗号分隔的列表——使用 shell 循环,或用 `--metric=all` 一次性
覆盖全部。

最快的复现路径:

```bash
# 全部 M1–M17 与 S1–S8(S5、S10 在 all 下会被跳过,见下注)
go run ./bench --metric=all --val-size=16384 --repeats=5

# S5(长稳定性)——需显式给出时长
go run ./bench --metric=s5 --s5-dur=1h --val-size=16384

# S10(冷却窗口扫描,约 66 分钟)——同样显式调用,不会被 all 触发
go run ./bench --metric=s10 --val-size=16384
```

按论文条目分述:

| 论文条目 | 指标 | 命令 |
|---|---|---|
| 定理 1 — 有限步收敛 | S7 | `go run ./bench --metric=s7 --val-size=16384` |
| 定理 3 — 冷却窗口充分性 | S10 | `go run ./bench --metric=s10 --val-size=16384` |
| 振荡表(伸缩次数、收缩次数、稳定时间) | M1, M5, M7 | `for m in m1 m5 m7; do go run ./bench --metric=$m --val-size=16384 --repeats=5; done` |
| 吞吐 vs. YCSB 工作负载 | M8 | `for w in ycsb-a ycsb-b ycsb-c ycsb-d ycsb-e ycsb-f; do go run ./bench --metric=m8 --workload=$w --repeats=5; done` |
| 决策间隔消融 | M11 | `go run ./bench --metric=m11 --val-size=16384` |
| 延迟 CDF / p99 长尾 | M13 | `go run ./bench --metric=m13 --val-size=16384` |
| 1 小时稳定性追踪 | S5 | `go run ./bench --metric=s5 --s5-dur=1h --val-size=16384` |
| 阶段性负载时序追踪 | S8 | `go run ./bench --metric=s8 --val-size=16384` |
| 并行扩展性 | M16, M17 | `for m in m16 m17; do go run ./bench --metric=$m; done` |

> **注意**:`--metric=all` 会跳过 `s5`(无默认时长)与 `s10`(约 66 分钟),
> 需要时请显式指定。

> **可复现范围**:工作负载使用 `gid + UnixNano` 作为随机种子(每次运行
> 不同),通过 `--repeats=N`(默认 5)生成 95% 置信区间而非 bit 级一致;
> 预加载阶段使用固定种子 `42`,因此各次运行的初始缓存状态相同。

---

## 测试

```bash
go test ./mmis/... -race
go test ./mcache/... -race
go vet ./...
```

---

## 引用

若在学术工作中使用 MMIS,请引用:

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

## 许可

MIT — 详见 [LICENSE](LICENSE)。

## 致谢

缓存底座(`mcache/`、`monitor/`、`ds/`、`rehash/`)抽取自
[`atoncooper/mcache`](https://github.com/atoncooper/mcache)。对比基线复现自
所引文献(SHARDS、DAC、MTR、ECR、Aleph 等),完整出处见 `mmis.tex` 参考
文献部分。
