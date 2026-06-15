package main

import (
	"context"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// ══════════════════════════════════════════════════════════════════════════════
// 1. DynamicAdaptiveClimb (arXiv 2025)
//    Berend, Dolev, Kumari, Mishra, Kogan-Sadetsky, Somani
//    "DynamicAdaptiveClimb: Adaptive Cache Replacement with Dynamic Resizing"
// ══════════════════════════════════════════════════════════════════════════════
//
// Core idea: maintain two promotion counters — one for the full cache, one for
// a top segment (fraction of cache).  By comparing their behaviour, infer
// whether the cache is under- or over-provisioned.
//
//   Under-provisioned: top-segment hit rate >> full-cache hit rate → EXPAND
//   Over-provisioned:  top-segment hit rate ≈  full-cache hit rate → SHRINK
//
// Shard-count adaptation:
//   "Top segment" ≡ hottest shards (those with highest hit rates).
//   If hot shards run much hotter than average → need more shards to spread load.
//   If all shards have similar hit rates → cache is underutilised → shrink.

const (
	dacTopFraction     = 0.25 // fraction of shards considered "top segment"
	dacExpandRatio     = 1.50 // top-seg hit rate / avg hit rate > this → expand
	dacShrinkRatio     = 1.10 // top-seg hit rate / avg hit rate < this → shrink
	dacMinObservations = 2000
	dacCoolExpand      = 6
	dacCoolShrink      = 12
)

type dacAlg struct {
	h            *algHarness
	expandVotes  int
	shrinkVotes  int
	cooldownLeft int
	// Per-shard hit counters (approximated via observer).
	shardHits    []atomic.Int64
	shardTotal   []atomic.Int64
}

func newDACAlg(h *algHarness) *dacAlg {
	a := &dacAlg{
		h:         h,
		shardHits: make([]atomic.Int64, maxShards),
		shardTotal: make([]atomic.Int64, maxShards),
	}
	// Register observer that tracks per-shard hit rates.
	h.cache.SetObserver(&dacObserver{a: a})
	return a
}

// dacObserver implements mcache.CacheObserver to track per-shard hit/miss.
type dacObserver struct {
	a *dacAlg
}
func (o *dacObserver) OnHit(key string) {
	sh := o.a.h.cache.ShardCount()
	// Approximate: use key hash to map to a shard-like bucket.
	idx := int(fnv64(key) % uint64(sh))
	if idx < len(o.a.shardHits) {
		o.a.shardHits[idx].Add(1)
		o.a.shardTotal[idx].Add(1)
	}
}
func (o *dacObserver) OnMiss(key string) {
	sh := o.a.h.cache.ShardCount()
	idx := int(fnv64(key) % uint64(sh))
	if idx < len(o.a.shardTotal) {
		o.a.shardTotal[idx].Add(1)
	}
}
func (o *dacObserver) OnSet(key string)  {}
func (o *dacObserver) OnDel(key string)  {}
func (o *dacObserver) OnEvict(key string) {}
func (o *dacObserver) OnRehashStart(_, _ int) {}
func (o *dacObserver) OnRehashDone() {}

func fnv64(s string) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

func (a *dacAlg) Run(ctx context.Context, decisions chan<- string) {
	tick := time.NewTicker(decisionMS)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			a.h.sample()
			a.makeDecision(decisions)
		case <-ctx.Done():
			return
		}
	}
}

func (a *dacAlg) makeDecision(decisions chan<- string) {
	curShards := a.h.cache.ShardCount()
	if curShards <= 0 {
		curShards = 4
	}
	if a.cooldownLeft > 0 {
		a.cooldownLeft--
	}

	// Gather per-shard hit rates.
	totalHits := int64(0)
	totalAccesses := int64(0)
	shardRates := make([]float64, curShards)
	for i := 0; i < curShards; i++ {
		h := a.shardHits[i].Load()
		t := a.shardTotal[i].Load()
		totalHits += h
		totalAccesses += t
		if t > 0 {
			shardRates[i] = float64(h) / float64(t)
		}
	}

	if totalAccesses < dacMinObservations {
		return
	}

	avgHitRate := float64(0)
	if totalAccesses > 0 {
		avgHitRate = float64(totalHits) / float64(totalAccesses)
	}

	// Find top-N shards by hit rate using partial selection.
	// The DAC paper: compare top-segment hit rate vs. full-cache hit rate.
	topN := int(math.Max(1, float64(curShards)*dacTopFraction))
	if topN > curShards {
		topN = curShards
	}
	topSum := float64(0)
	topCount := 0
	copied := make([]float64, curShards)
	copy(copied, shardRates)
	// Partial selection: bubble top-N to front.
	for n := 0; n < topN; n++ {
		best := n
		for i := n + 1; i < curShards; i++ {
			if copied[i] > copied[best] {
				best = i
			}
		}
		copied[n], copied[best] = copied[best], copied[n]
		if copied[n] > 0 {
			topSum += copied[n]
			topCount++
		}
	}
	topAvg := float64(0)
	if topCount > 0 {
		topAvg = topSum / float64(topCount)
	}

	curKeys := float64(a.h.cache.Len())
	perShard := curKeys / float64(curShards)
	ratio := float64(0)
	if avgHitRate > 0 {
		ratio = topAvg / avgHitRate
	}

	decision := "HOLD"
	target := curShards

	// Under-provisioned: top shards much hotter than average → EXPAND.
	if ratio > dacExpandRatio && perShard > float64(targetPerShd)*1.5 &&
		curShards < maxShards && !a.h.cache.IsRehashing() && a.cooldownLeft == 0 {
		a.expandVotes++
		a.shrinkVotes = 0
	} else {
		a.expandVotes = 0
	}

	// Over-provisioned: all shards similar → SHRINK.
	if ratio < dacShrinkRatio && ratio > 0 && curShards > minShards &&
		!a.h.cache.IsRehashing() && a.cooldownLeft == 0 {
		a.shrinkVotes++
		a.expandVotes = 0
	} else {
		a.shrinkVotes = 0
	}

	if a.expandVotes >= 3 {
		target = curShards * 2
		if target > maxShards {
			target = maxShards
		}
		decision = "EXPAND"
		a.expandVotes = 0
		a.cooldownLeft = dacCoolExpand
	} else if a.shrinkVotes >= 6 {
		target = curShards / 2
		if target < minShards {
			target = minShards
		}
		decision = "SHRINK"
		a.shrinkVotes = 0
		a.cooldownLeft = dacCoolShrink
	}

	msg := fmt.Sprintf("DAC topAvg=%.3f avg=%.3f ratio=%.2f ps=%.0f sh=%d→%d %s",
		topAvg, avgHitRate, ratio, perShard, curShards, target, decision)
	select {
	case decisions <- msg:
	default:
	}

	if decision != "HOLD" {
		a.h.doResize(target)
	}
}

// ══════════════════════════════════════════════════════════════════════════════
// 2. Miss-Tag Resizing (ISLPED 2002)
//    Zhang & Asanović, "Fine-Grain CAM-Tag Cache Resizing Using Miss Tags"
// ══════════════════════════════════════════════════════════════════════════════
//
// The Miss Tags are a duplicate tag array representing the full-sized cache.
// On each regular cache miss, we consult the Miss Tags:
//   Miss Tag hit  → full-size cache WOULD have avoided this miss → cache too small
//   Miss Tag miss → even a full cache couldn't help           → cache adequate
//
// Miss-tag-hit-rate (MHR) = Miss Tag hits / total cache misses over a window.
//   MHR > upper bound (5–10/32K) → EXPAND
//   MHR < lower bound            → SHRINK
//
// For shard-count adaptation: "Miss Tags" track recently evicted keys.
// If a cache miss would have been a hit with more shards (i.e. the key was
// recently evicted due to per-shard capacity pressure), it's a "Miss Tag hit".

const (
	mtrGhostSize    = 4096 // ghost cache entries (track recently evicted)
	mtrIntervalMin  = 1000 // minimum misses before evaluation
	mtrExpandBound  = 0.12 // MHR > 12% → expand
	mtrShrinkBound  = 0.03 // MHR < 3%  → shrink
	mtrCoolExpand   = 6
	mtrCoolShrink   = 12
)

type mtrAlg struct {
	h            *algHarness
	ghostMu      sync.Mutex
	ghost        map[uint64]struct{} // recently evicted key hashes
	ghostRing    []uint64            // FIFO ring buffer for ghost entries
	ghostIdx     int
	missCount    atomic.Int64
	ghostHitCount atomic.Int64 // misses that hit in ghost
	expandVotes  int
	shrinkVotes  int
	cooldownLeft int
	lastEval     int64
}

func newMTRAlg(h *algHarness) *mtrAlg {
	a := &mtrAlg{
		h:         h,
		ghost:     make(map[uint64]struct{}, mtrGhostSize),
		ghostRing: make([]uint64, mtrGhostSize),
	}
	h.cache.SetObserver(&mtrObserver{a: a})
	return a
}

type mtrObserver struct {
	a *mtrAlg
}
func (o *mtrObserver) OnHit(key string)  {}
func (o *mtrObserver) OnMiss(key string) {
	o.a.missCount.Add(1)
	kh := fnv64(key)
	o.a.ghostMu.Lock()
	_, ok := o.a.ghost[kh]
	o.a.ghostMu.Unlock()
	if ok {
		o.a.ghostHitCount.Add(1)
	}
}
func (o *mtrObserver) OnSet(key string)  {}
func (o *mtrObserver) OnDel(key string)  {}
func (o *mtrObserver) OnEvict(key string) {
	kh := fnv64(key)
	o.a.ghostMu.Lock()
	if _, ok := o.a.ghost[kh]; !ok {
		old := o.a.ghostRing[o.a.ghostIdx]
		if old != 0 {
			delete(o.a.ghost, old)
		}
		o.a.ghostRing[o.a.ghostIdx] = kh
		o.a.ghostIdx = (o.a.ghostIdx + 1) % mtrGhostSize
		o.a.ghost[kh] = struct{}{}
	}
	o.a.ghostMu.Unlock()
}
func (o *mtrObserver) OnRehashStart(_, _ int) {}
func (o *mtrObserver) OnRehashDone() {}

func (a *mtrAlg) Run(ctx context.Context, decisions chan<- string) {
	tick := time.NewTicker(decisionMS)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			a.h.sample()
			a.makeDecision(decisions)
		case <-ctx.Done():
			return
		}
	}
}

func (a *mtrAlg) makeDecision(decisions chan<- string) {
	misses := a.missCount.Load()
	if misses < mtrIntervalMin {
		return
	}
	ghostHits := a.ghostHitCount.Load()
	missDelta := misses - a.lastEval
	if missDelta <= 0 {
		return
	}
	_ = missDelta

	curShards := a.h.cache.ShardCount()
	if curShards <= 0 {
		curShards = 4
	}
	if a.cooldownLeft > 0 {
		a.cooldownLeft--
	}

	mhr := float64(ghostHits) / float64(misses)
	// Reset counters after evaluation (decaying window).
	a.missCount.Store(0)
	a.ghostHitCount.Store(0)
	a.lastEval = 0

	curKeys := float64(a.h.cache.Len())
	perShard := curKeys / float64(curShards)

	decision := "HOLD"
	target := curShards

	// Expand: high miss-tag-hit-rate means cache is undersized.
	if mhr > mtrExpandBound && perShard > float64(targetPerShd)*1.5 &&
		curShards < maxShards && !a.h.cache.IsRehashing() && a.cooldownLeft == 0 {
		a.expandVotes++
		a.shrinkVotes = 0
	} else {
		a.expandVotes = 0
	}

	if mhr < mtrShrinkBound && curShards > minShards &&
		!a.h.cache.IsRehashing() && a.cooldownLeft == 0 {
		a.shrinkVotes++
		a.expandVotes = 0
	} else {
		a.shrinkVotes = 0
	}

	if a.expandVotes >= 3 {
		target = curShards * 2
		if target > maxShards {
			target = maxShards
		}
		decision = "EXPAND"
		a.expandVotes = 0
		a.cooldownLeft = mtrCoolExpand
	} else if a.shrinkVotes >= 6 {
		target = curShards / 2
		if target < minShards {
			target = minShards
		}
		decision = "SHRINK"
		a.shrinkVotes = 0
		a.cooldownLeft = mtrCoolShrink
	}

	msg := fmt.Sprintf("MTR mhr=%.3f ps=%.0f sh=%d→%d %s",
		mhr, perShard, curShards, target, decision)
	select {
	case decisions <- msg:
	default:
	}

	if decision != "HOLD" {
		a.h.doResize(target)
	}
}

// ══════════════════════════════════════════════════════════════════════════════
// 3. ECR-Adapted (JSA 2021)
//    Agarwalla, Das, Sahu — "Efficient Cache Resizing for DRAM-based LLCs"
// ══════════════════════════════════════════════════════════════════════════════
//
// ECR monitors per-bank access load and powers off underutilised banks.
// Adapted to shard-count: track per-shard "hotness" via access counters.
// If many shards are cold (< 20% of average load), consolidate (shrink).
// If most shards are hot (> 80% of max load), expand.

const (
	ecrColdThreshold = 0.20 // shard load < 20% of avg → "cold"
	ecrHotThreshold  = 0.80 // shard load > 80% of max → "hot"
	ecrCoolExpand    = 6
	ecrCoolShrink    = 12
)

type ecrAlg struct {
	h            *algHarness
	perShardOps  []atomic.Int64 // access count per shard
	expandVotes  int
	shrinkVotes  int
	cooldownLeft int
}

func newECRAlg(h *algHarness) *ecrAlg {
	a := &ecrAlg{
		h:           h,
		perShardOps: make([]atomic.Int64, maxShards),
	}
	h.cache.SetObserver(&ecrObserver{a: a})
	return a
}

type ecrObserver struct {
	a *ecrAlg
}
func (o *ecrObserver) OnHit(key string) {
	sh := o.a.h.cache.ShardCount()
	idx := int(fnv64(key) % uint64(sh))
	if idx < len(o.a.perShardOps) {
		o.a.perShardOps[idx].Add(1)
	}
}
func (o *ecrObserver) OnMiss(key string) {
	sh := o.a.h.cache.ShardCount()
	idx := int(fnv64(key) % uint64(sh))
	if idx < len(o.a.perShardOps) {
		o.a.perShardOps[idx].Add(1)
	}
}
func (o *ecrObserver) OnSet(key string)  {}
func (o *ecrObserver) OnDel(key string)  {}
func (o *ecrObserver) OnEvict(key string) {}
func (o *ecrObserver) OnRehashStart(_, _ int) {}
func (o *ecrObserver) OnRehashDone() {}

func (a *ecrAlg) Run(ctx context.Context, decisions chan<- string) {
	tick := time.NewTicker(decisionMS)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			a.h.sample()
			a.makeDecision(decisions)
		case <-ctx.Done():
			return
		}
	}
}

func (a *ecrAlg) makeDecision(decisions chan<- string) {
	curShards := a.h.cache.ShardCount()
	if curShards <= 0 {
		curShards = 4
	}
	if a.cooldownLeft > 0 {
		a.cooldownLeft--
	}

	// Compute average and max per-shard load.
	totalOps := int64(0)
	maxOps := int64(0)
	activeShards := 0
	for i := 0; i < curShards; i++ {
		ops := a.perShardOps[i].Swap(0) // read and reset
		totalOps += ops
		if ops > maxOps {
			maxOps = ops
		}
		if ops > 0 {
			activeShards++
		}
	}

	if activeShards == 0 || totalOps == 0 {
		return
	}
	avgOps := float64(totalOps) / float64(activeShards)

	// Count cold and hot shards (based on max, since we reset).
	coldCount := 0
	hotCount := 0
	for i := 0; i < curShards; i++ {
		// Re-read (may race but approximation is fine).
		ops := a.perShardOps[i].Load()
		if float64(ops) < avgOps*ecrColdThreshold {
			coldCount++
		}
		if float64(ops) > avgOps*2.0 { // >2x average → hot
			hotCount++
		}
	}
	_ = hotCount

	curKeys := float64(a.h.cache.Len())
	perShard := curKeys / float64(curShards)

	decision := "HOLD"
	target := curShards

	// Expand: high per-shard load and no cold shards (all shards busy).
	coldFrac := float64(coldCount) / float64(curShards)
	if coldFrac < 0.10 && perShard > float64(targetPerShd)*2 &&
		curShards < maxShards && !a.h.cache.IsRehashing() && a.cooldownLeft == 0 {
		a.expandVotes++
		a.shrinkVotes = 0
	} else {
		a.expandVotes = 0
	}

	// Shrink: many cold shards (underutilised).
	if coldFrac > 0.40 && curShards > minShards &&
		!a.h.cache.IsRehashing() && a.cooldownLeft == 0 {
		a.shrinkVotes++
		a.expandVotes = 0
	} else {
		a.shrinkVotes = 0
	}

	if a.expandVotes >= 3 {
		target = curShards * 2
		if target > maxShards {
			target = maxShards
		}
		decision = "EXPAND"
		a.expandVotes = 0
		a.cooldownLeft = ecrCoolExpand
	} else if a.shrinkVotes >= 6 {
		target = curShards / 2
		if target < minShards {
			target = minShards
		}
		decision = "SHRINK"
		a.shrinkVotes = 0
		a.cooldownLeft = ecrCoolShrink
	}

	msg := fmt.Sprintf("ECR coldFrac=%.2f ps=%.0f sh=%d→%d %s",
		coldFrac, perShard, curShards, target, decision)
	select {
	case decisions <- msg:
	default:
	}

	if decision != "HOLD" {
		a.h.doResize(target)
	}
}

// ══════════════════════════════════════════════════════════════════════════════
// 4. Aleph-Predictive — conceptually inspired by Aleph Filter (arXiv 2024)
//    Dayan, Bercea, Pagh — "Aleph Filter: To Infinity in Constant Time"
// ══════════════════════════════════════════════════════════════════════════════
//
// NOTE: Aleph Filter is a probabilistic membership filter, not a cache-resizing
// algorithm. This implementation adapts only the predictive principle:
// estimate future working-set size via growth-rate tracking and pre-expand.
//
//   growth_rate  = Δkeys / Δt
//   predicted_n  = current_keys + growth_rate * lookahead_horizon
//   if predicted_n > current_capacity: pre-expand
//   if predicted_n < current_capacity * 0.5: pre-shrink

const (
	alephLookahead   = 5.0 // seconds ahead to predict
	alephExpandRatio = 1.3 // predicted / capacity > this → expand
	alephShrinkRatio = 0.4 // predicted / capacity < this → shrink
	alephCoolExpand  = 12 // longer cooldown for predictive (avoid over-reaction)
	alephCoolShrink  = 24
)

type alephAlg struct {
	h            *algHarness
	prevKeys     int64
	prevTime     time.Time
	growthRate   float64 // smoothed keys/s
	expandVotes  int
	shrinkVotes  int
	cooldownLeft int
}

func newAlephAlg(h *algHarness) *alephAlg {
	return &alephAlg{
		h:        h,
		prevTime: time.Now(),
	}
}

func (a *alephAlg) Run(ctx context.Context, decisions chan<- string) {
	tick := time.NewTicker(decisionMS)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			a.h.sample()
			a.makeDecision(decisions)
		case <-ctx.Done():
			return
		}
	}
}

func (a *alephAlg) makeDecision(decisions chan<- string) {
	now := time.Now()
	dt := now.Sub(a.prevTime).Seconds()
	if dt <= 0 {
		dt = 0.5
	}
	curKeys := int64(a.h.cache.Len())
	keyDelta := float64(curKeys - a.prevKeys)
	a.prevKeys = curKeys
	a.prevTime = now

	// Exponential smoothing of growth rate.
	instantGrowth := keyDelta / dt
	if a.growthRate == 0 {
		a.growthRate = instantGrowth
	} else {
		a.growthRate = a.growthRate*0.7 + instantGrowth*0.3
	}

	curShards := a.h.cache.ShardCount()
	if curShards <= 0 {
		curShards = 4
	}
	if a.cooldownLeft > 0 {
		a.cooldownLeft--
	}

	// Predict future key count.
	predictedKeys := float64(curKeys) + a.growthRate*alephLookahead
	capacity := float64(cacheMaxSize)
	predictedRatio := predictedKeys / capacity

	perShard := float64(curKeys) / float64(curShards)

	decision := "HOLD"
	target := curShards

	// Expand: predicted growth will exceed current capacity.
	if predictedRatio > alephExpandRatio && perShard > float64(targetPerShd)*1.5 &&
		curShards < maxShards && !a.h.cache.IsRehashing() && a.cooldownLeft == 0 {
		a.expandVotes++
		a.shrinkVotes = 0
	} else {
		a.expandVotes = 0
	}

	// Shrink: predicted usage is far below capacity.
	if predictedRatio < alephShrinkRatio && a.growthRate <= 0 &&
		curShards > minShards && !a.h.cache.IsRehashing() && a.cooldownLeft == 0 {
		a.shrinkVotes++
		a.expandVotes = 0
	} else {
		a.shrinkVotes = 0
	}

	if a.expandVotes >= 3 {
		target = curShards * 2
		if target > maxShards {
			target = maxShards
		}
		decision = "EXPAND"
		a.expandVotes = 0
		a.cooldownLeft = alephCoolExpand
	} else if a.shrinkVotes >= 6 {
		target = curShards / 2
		if target < minShards {
			target = minShards
		}
		decision = "SHRINK"
		a.shrinkVotes = 0
		a.cooldownLeft = alephCoolShrink
	}

	msg := fmt.Sprintf("ALEPH pred=%.0f grow=%.0f/s sh=%d→%d %s",
		predictedKeys, a.growthRate, curShards, target, decision)
	select {
	case decisions <- msg:
	default:
	}

	if decision != "HOLD" {
		a.h.doResize(target)
	}
}

