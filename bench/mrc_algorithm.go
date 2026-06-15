package main

import (
	"context"
	"fmt"
	"time"
)

// mrcAlg adapts shard count using Miss Ratio Curve (MRC) guidance.
//
// Core idea: the MRC tells us how well the cache is performing at its current
// capacity (cacheMaxSize entries).  High miss ratio means the working set
// exceeds cache capacity.  Low miss ratio means the cache is oversized.
//
// Shard decisions use entries-per-shard as the primary scaling metric:
//   - EXPAND when per-shard load > 3*target (cache is overloaded, more shards
//     reduce lock contention) AND MRC confirms high miss ratio
//   - SHRINK when per-shard load < target/2 (cache is underloaded, fewer
//     shards save memory) AND MRC confirms low miss ratio
//   - HOLD otherwise
//
// Target: ~200 entries/shard (targetPerShd).  With 10000-entry cache,
// optimal is ~50 shards → nearest power of 2 = 64.
//
// A cooldown period after each structural change prevents oscillation.

const (
	mrcMinObservations = 50000
	mrcHighMR          = 0.03 // MRC miss ratio suggesting cache pressure
	mrcLowMR           = 0.01 // MRC miss ratio suggesting cache has slack
	mrcExpandVotes     = 3
	mrcShrinkVotes     = 6
	mrcCoolExpand      = 6  // cooldown windows after expand (3 s)
	mrcCoolShrink      = 12 // cooldown windows after shrink (6 s)
	// Per-shard load thresholds (multiples of targetPerShd=200).
	mrcExpandLoad = 2.0 // entries/shard > 2*200 = 400 → consider expand
	mrcShrinkLoad = 0.5 // entries/shard < 0.5*200 = 100 → consider shrink
)

type mrcAlg struct {
	h          *algHarness
	builder    interface {
		MissRatio(int) float64
		TotalRefs() int64
		Reset()
	}
	label        string
	expandVotes  int
	shrinkVotes  int
	cooldownLeft int
}

func newShardsAlg(h *algHarness) *mrcAlg {
	mrc := NewShardsMRC(shardsK)
	h.cache.SetObserver(mrc)
	return &mrcAlg{h: h, builder: mrc, label: "SHARDS"}
}

func newCukiAlg(h *algHarness) *mrcAlg {
	mrc := NewCukiMRC(cukiTableSize)
	h.cache.SetObserver(mrc)
	return &mrcAlg{h: h, builder: mrc, label: "Cuki"}
}

func (a *mrcAlg) Run(ctx context.Context, decisions chan<- string) {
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

func (a *mrcAlg) makeDecision(decisions chan<- string) {
	refs := a.builder.TotalRefs()
	if refs < mrcMinObservations {
		return
	}

	curShards := a.h.cache.ShardCount()
	if curShards <= 0 {
		curShards = 4
	}
	if a.cooldownLeft > 0 {
		a.cooldownLeft--
	}

	curKeys := int64(a.h.cache.Len())
	perShard := float64(curKeys) / float64(curShards)
	mrCurrent := a.builder.MissRatio(cacheMaxSize)

	decision := "HOLD"
	target := curShards

	// Expand: per-shard load is high (cache under pressure) AND MRC
	// confirms elevated miss ratio.
	if perShard > float64(targetPerShd)*mrcExpandLoad &&
		mrCurrent > mrcHighMR &&
		curShards < maxShards && !a.h.cache.IsRehashing() &&
		a.cooldownLeft == 0 {
		a.expandVotes++
		a.shrinkVotes = 0
	} else {
		a.expandVotes = 0
	}

	// Shrink: per-shard load is low (cache has slack) AND MRC confirms
	// low miss ratio (cache is oversized for the working set).
	if perShard < float64(targetPerShd)*mrcShrinkLoad &&
		mrCurrent < mrcLowMR &&
		curShards > minShards && !a.h.cache.IsRehashing() &&
		a.cooldownLeft == 0 {
		a.shrinkVotes++
		a.expandVotes = 0
	} else {
		a.shrinkVotes = 0
	}

	if a.expandVotes >= mrcExpandVotes {
		target = curShards * 2
		if target > maxShards {
			target = maxShards
		}
		decision = "EXPAND"
		a.expandVotes = 0
		a.shrinkVotes = 0
		a.cooldownLeft = mrcCoolExpand
	} else if a.shrinkVotes >= mrcShrinkVotes {
		target = curShards / 2
		if target < minShards {
			target = minShards
		}
		decision = "SHRINK"
		a.expandVotes = 0
		a.shrinkVotes = 0
		a.cooldownLeft = mrcCoolShrink
	}

	msg := fmt.Sprintf("%s ps=%.0f mr=%.3f sh=%d→%d %s",
		a.label, perShard, mrCurrent, curShards, target, decision)
	select {
	case decisions <- msg:
	default:
	}

	if decision != "HOLD" {
		a.h.doResize(target)
	}
}
