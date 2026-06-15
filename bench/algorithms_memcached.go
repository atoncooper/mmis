package main

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"
)

// ── Memcached-style Algorithm ──────────────────────────────────────────────
//
// Models memcached's segmented-locking hash table with slab allocation.
//
// Key characteristics:
//  1. Per-bucket locking — each hash bucket (shard) independently locked,
//     enabling high-concurrency reads/writes without global serialisation.
//  2. Slab allocator — fixed-size memory classes reduce fragmentation.
//     Items assigned to the smallest slab that fits (powers of 2).
//  3. Expansion: items/hashpower > 1.5 → double table size.
//     Background maintenance thread migrates buckets incrementally.
//  4. Never shrinks — once expanded, the table stays at that size.
//     This trades permanent memory overhead for oscillation immunity.
//
// Reference:
//   Nishtala et al., "Scaling Memcache at Facebook," NSDI 2013.
//   Triplett et al., "Resizable, Scalable, Concurrent Hash Tables,"
//   USENIX ATC 2011.

type mcAlg struct {
	h            *algHarness
	slabClasses  []int64   // per-slab-class memory (bytes)
	slabCount    int       // number of slab classes
	lastTime     time.Time
	expandVotes  int
}

func newMCAlg(h *algHarness) *mcAlg {
	// Slab classes: powers of 2 from 64B to 1MB (memcached-like)
	numClasses := 15
	slabs := make([]int64, numClasses)
	// Initialize slab memory tracking
	return &mcAlg{
		h:           h,
		slabClasses: slabs,
		slabCount:   numClasses,
		lastTime:    time.Now(),
	}
}

func (a *mcAlg) slabClass(valSize int) int {
	// memcached slab class: round up to power of 2, min 64B
	class := 0
	size := 64
	for size < valSize && class < a.slabCount-1 {
		size <<= 1
		class++
	}
	return class
}

func (a *mcAlg) Run(ctx context.Context, decisions chan<- string) {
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

func (a *mcAlg) makeDecision(decisions chan<- string) {
	curShards := a.h.shards.Load()
	entries := a.h.entries.Load()

	// MC load factor: items / hashpower (hashpower = shard count for us)
	// Expand when > 1.5×, typical memcached threshold
	loadFactor := float64(entries) / float64(curShards)
	if loadFactor < 0 {
		loadFactor = 0
	}

	const mcExpandLoadFactor = 1.5 // items per bucket trigger
	const mcExpandVotes = 2        // confirmation windows

	decision := "HOLD"
	var target int64 = curShards

	if curShards < int64(minShards) {
		target = int64(minShards)
	}

	if loadFactor > mcExpandLoadFactor && curShards < int64(maxShards) {
		a.expandVotes++
		if a.expandVotes >= mcExpandVotes {
			target = curShards * 2
			if target > int64(maxShards) {
				target = int64(maxShards)
			}
			decision = "EXPAND"
			a.expandVotes = 0
		}
	} else {
		a.expandVotes = 0
		// MC never shrinks — once expanded, stays there.
		// This is deliberate: memory is cheaper than oscillation.
		decision = "HOLD"
	}

	msg := fmt.Sprintf("MC lf=%.2f sh=%d→%d %s",
		loadFactor, curShards, target, decision)
	select {
	case decisions <- msg:
	default:
	}

	if decision == "EXPAND" {
		a.h.doResize(int(target))
	}

	// Track slab class memory (simulated)
	valSize := *valSize
	slabClass := a.slabClass(valSize)
	if slabClass >= 0 && slabClass < len(a.slabClasses) {
		atomic.AddInt64(&a.slabClasses[slabClass], int64(entries)*int64(valSize))
	}
}
