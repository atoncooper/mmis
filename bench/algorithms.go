package main

import (
	"context"
	"fmt"
	"time"

	"github.com/atoncooper/mmis/mcache"
	"github.com/atoncooper/mmis/mmis"
)

type staticAlg struct{ h *algHarness }
func (a *staticAlg) Run(ctx context.Context, _ chan<- string) {
	tick := time.NewTicker(decisionMS); defer tick.Stop()
	for { select { case <-tick.C: a.h.sample(); case <-ctx.Done(): return } }
}

// loadFactorAlg models production hash-table resizing policies faithful to
// Redis dict.c and memcached assoc.c.  Both use a binary threshold check —
// no voting, no scoring — with mutual exclusion via the rehash/expanding flag.
//
// Load factor = entries / shards     (analogous to used/size in Redis,
//                                     hash_items/hashsize in memcached)
//
// Redis dict.c  (https://github.com/redis/redis/blob/unstable/src/dict.c)
//   _dictExpandIfNeeded():
//     expand when (used >= size) && (dict_can_resize || used/size > 5)
//     →  normal:  per-shard load > target * 1.0
//     →  BGSAVE:  per-shard load > target * 5.0  (we model the normal path)
//   htNeedsResize():
//     shrink when used*100/size < HASHTABLE_MIN_FILL (10)
//     →  per-shard load < target * 0.10
//   Mutual exclusion: dictIsRehashing(d) → IsRehashing()
//
// memcached assoc.c  (https://github.com/memcached/memcached/blob/master/assoc.c)
//   assoc_insert():
//     expand when !expanding && hash_items > hashsize * 1.5
//     →  per-shard load > target * 1.5
//   shrink: never
//   Mutual exclusion: bool expanding → IsRehashing()
type loadFactorAlg struct {
	h         *algHarness
	expandMul float64 // expand when entries/shard > targetPerShd * expandMul
	shrinkMul float64 // shrink when entries/shard < targetPerShd * shrinkMul (<0 = never)
	label     string
}

func (a *loadFactorAlg) Run(ctx context.Context, decisions chan<- string) {
	tick := time.NewTicker(decisionMS); defer tick.Stop()
	for {
		select {
		case <-tick.C:
			a.h.sample()
			curKeys := int64(a.h.cache.Len())
			curSh := a.h.cache.ShardCount()
			perShard := float64(curKeys) / float64(curSh)
			decision, target := "HOLD", curSh

			// Expand: binary check with IsRehashing() mutual exclusion
			// (cf. Redis dictIsRehashing, memcached expanding flag).
			if perShard > float64(targetPerShd)*a.expandMul &&
				!a.h.cache.IsRehashing() && curSh < maxShards {
				target = curSh * 2
				decision = "EXPAND"
			}

			// Shrink: binary check (cf. Redis htNeedsResize in serverCron).
			if a.shrinkMul >= 0 &&
				perShard < float64(targetPerShd)*a.shrinkMul &&
				!a.h.cache.IsRehashing() && curSh > minShards {
				target = curSh / 2
				decision = "SHRINK"
			}

			msg := fmt.Sprintf("%s perSh=%.0f %d→%d %s",
				a.label, perShard, curSh, target, decision)
			select { case decisions <- msg: default: }
			if decision != "HOLD" {
				a.h.doResize(target)
			}
		case <-ctx.Done():
			return
		}
	}
}

func newRedisLF(h *algHarness) *loadFactorAlg {
	return &loadFactorAlg{h: h,
		expandMul: 1.0,  // used >= size
		shrinkMul: 0.10, // HASHTABLE_MIN_FILL = 10%
		label:     "LF-Redis",
	}
}
func newMCLF(h *algHarness) *loadFactorAlg {
	return &loadFactorAlg{h: h,
		expandMul: 1.5, // hash_items > hashsize * 1.5
		shrinkMul: -1,  // never shrinks
		label:     "LF-MC",
	}
}

// cooldownOnlyAlg is a minimal MBR variant for Theorem 3 validation.
// It uses ONLY eviction rate (> 10/s) as the expansion signal, with
// the identical cooldown + quiet-confirmation mechanism as MBR.
// No scorecard, no MRC, no PID — just cooldown-gated shrink.
// If this algorithm also achieves zero oscillation, cooldown alone
// is sufficient (Theorem 3).
type cooldownOnlyAlg struct {
	h             *algHarness
	provider      *mmis.DefaultStatsProvider
}

func (a *cooldownOnlyAlg) Run(ctx context.Context, decisions chan<- string) {
	pid := mmis.NewPIDController(mmis.DefaultPIDConfig())
	a.provider = mmis.NewDefaultStatsProvider(a.h.cache, a.h.mon, pid)
	a.h.cache.SetObserver(a.provider.Observer())

	tick := time.NewTicker(decisionMS)
	defer tick.Stop()

	const (
		coolWindows  = 12 // 6 s cooldown   (match MBR shrinkCooldownWindows)
		quietWindows = 6  // 3 s quiet      (match MBR shrinkQuietWindows)
		confirmWin   = 2  // sustained pressure windows (match MBR pressureWindows)
	)

	cooldownLeft := 0
	quietLeft := 0
	pressureCount := 0

	for {
		select {
		case <-tick.C:
			a.h.sample()
			stats := a.provider.GetLatestStats()
			curSh := a.h.cache.ShardCount()
			underPressure := stats.EvictionsPerSec > 10

			decision, target := "HOLD", curSh

			if underPressure {
				pressureCount++
				quietLeft = 0
				if pressureCount >= confirmWin && curSh < maxShards &&
					!a.h.cache.IsRehashing() {
					target = curSh * 2
					if target > maxShards {
						target = maxShards
					}
					decision = "EXPAND"
					pressureCount = 0
					cooldownLeft = coolWindows
				}
			} else {
				pressureCount = 0
				if cooldownLeft > 0 {
					cooldownLeft--
				} else {
					quietLeft++
					if quietLeft >= quietWindows && curSh > minShards &&
						!a.h.cache.IsRehashing() {
						target = curSh / 2
						if target < minShards {
							target = minShards
						}
						decision = "SHRINK"
						quietLeft = 0
						cooldownLeft = coolWindows
					}
				}
			}

			msg := fmt.Sprintf("CO-DOWN %s ev=%.1f/s cd=%d %d→%d",
				decision, stats.EvictionsPerSec, cooldownLeft, curSh, target)
			select {
			case decisions <- msg:
			default:
			}
			if decision != "HOLD" {
				a.h.doResize(target)
			}

		case <-ctx.Done():
			return
		}
	}
}

type naiveAlg struct {
	h           *algHarness
	expandVotes int; shrinkVotes int
	lastEv      float64; lastKeys int64; lastTime time.Time
}
func (a *naiveAlg) Run(ctx context.Context, decisions chan<- string) {
	tick := time.NewTicker(decisionMS); defer tick.Stop()
	for {
		select {
		case <-tick.C:
			now := time.Now(); dt := now.Sub(a.lastTime).Seconds()
			if dt <= 0 { dt = 0.5 }; a.lastTime = now; a.h.sample()
			curKeys := int64(a.h.cache.Len())
			kd := curKeys - a.lastKeys; a.lastKeys = curKeys
			ev := a.lastEv * 0.7
			if float64(curKeys)/float64(cacheMaxSize) > 0.95 && kd < 100 { ev = 200
			} else if kd < 0 { ev = float64(-kd) / dt }
			a.lastEv = ev
			curSh := a.h.cache.ShardCount(); decision, target := "HOLD", curSh
			if ev > 100 { a.expandVotes++; a.shrinkVotes = 0 } else { a.expandVotes = 0 }
			if a.expandVotes >= 3 && curSh < maxShards {
				target = curSh * 2; decision = "EXPAND"; a.expandVotes = 0
			}
			if ev < 5 { a.shrinkVotes++ } else { a.shrinkVotes = 0 }
			if a.shrinkVotes >= 8 && curSh > minShards {
				target = curSh / 2; decision = "SHRINK"; a.shrinkVotes = 0
			}
			msg := fmt.Sprintf("NAIVE ev=%.0f/s %d→%d %s", ev, curSh, target, decision)
			select { case decisions <- msg: default: }
			if decision != "HOLD" { a.h.doResize(target) }
		case <-ctx.Done(): return
		}
	}
}

type mbrAlg struct {
	h        *algHarness
	provider *mmis.DefaultStatsProvider
	mrc      *mmis.MRCCollector
}
func (a *mbrAlg) Run(ctx context.Context, decisions chan<- string) {
	migCfg := mmis.MigratorConfig{
		CheckInterval: 100 * time.Millisecond, MaxMigrationTime: 2 * time.Minute,
		PauseOnCPUThreshold: 0.95, PauseOnMemThreshold: 0.95,
		TargetLoadPerShard: targetPerShd, TargetMemoryPerShard: targetMemPerShd,
		MinShards: minShards, MaxShards: maxShards,
	}
	pid := mmis.NewPIDController(mmis.DefaultPIDConfig())
	mrc := mmis.NewMRCCollector(65536)
	matrix := mmis.NewFeatureMatrix(120)
	provider := mmis.NewDefaultStatsProvider(a.h.cache, a.h.mon, pid)
	provider.SetMRC(mrc)
	composite := mcache.NewMultiObserver(provider.Observer(), mrc)
	a.h.cache.SetObserver(composite)
	a.provider = provider
	a.mrc = mrc
	decCh := make(chan mmis.DecisionEvent, 32)
	execCh := make(chan mmis.DecisionEvent, 32)
	w := mmis.DefaultWeights()
	go mmis.RunDecisionLoop(ctx, provider, matrix, decCh,
		mmis.WithInterval(decisionMS), mmis.WithMatrixCapacity(120),
		mmis.WithPID(mmis.DefaultPIDConfig()), mmis.WithWeights(w),
		mmis.WithMigratorConfig(migCfg))
	go mmis.RunMigrationExecutor(ctx, execCh, a.h.cache, a.h.mon, provider, migCfg)
	for {
		select {
		case e, ok := <-decCh:
			if !ok { return }
			select { case execCh <- e: default: }
			a.h.sample()
			mrCurrent := mrc.MissRatio(cacheMaxSize)
			msg := fmt.Sprintf("MBR score=%.2f mr=%.3f shards=%d %s",
				e.Score, mrCurrent, a.h.shards.Load(), e.Decision)
			select { case decisions <- msg: default: }
		case <-ctx.Done(): return
		}
	}
}

