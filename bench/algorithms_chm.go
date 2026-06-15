package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// ── JDK8 ConcurrentHashMap-style Algorithm ─────────────────────────────────
//
// Models CHM's cooperative resize with per-bin locking.
//
// Key characteristics:
//  1. Lock striping — each bin (shard) independently locked.
//     First node of each bin acts as the lock owner.
//  2. Cooperative migration — during resize, worker threads encountering
//     bins in the old table help migrate them to the new table (transfer()).
//  3. ForwardingNode — placeholder in old table pointing to new table,
//     enabling lock-free reads during migration.
//  4. sizeCtl — coordination variable for resize:
//       > 0: next expansion threshold
//       < 0: -(1 + #threads helping with resize)
//       0:  default
//  5. Expansion at 75% load factor — when items/total_capacity ≥ 0.75.
//  6. TreeBin — when a bin exceeds 8 nodes, convert to red-black tree
//     (approximated here as bin-depth tracking).
//
// Reference:
//   Doug Lea, "ConcurrentHashMap in JDK 8," java.util.concurrent, 2014.

const (
	chmLoadFactor    = 0.75  // trigger expansion at 75% full
	chmTreeifyThresh = 8     // convert to tree at 8+ nodes per bin
	chmConfirmWindows = 2    // sustained pressure windows
)

type chmAlg struct {
	h              *algHarness
	sizeCtl        atomic.Int64 // CHM resize control
	helpingThreads atomic.Int32 // count of threads helping with migration
	forwarding     sync.Map     // key → forwarding shard during migration
	binDepths      []atomic.Int64 // per-bin node count for treeify detection
	lastTime       time.Time
	expandVotes    int
}

func newCHMAlg(h *algHarness) *chmAlg {
	chm := &chmAlg{
		h:         h,
		binDepths: make([]atomic.Int64, 256), // max shards
		lastTime:  time.Now(),
	}
	// Default: resize at 75% of capacity
	chm.sizeCtl.Store(int64(float64(cacheMaxSize) * chmLoadFactor))
	return chm
}

func (a *chmAlg) Run(ctx context.Context, decisions chan<- string) {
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

func (a *chmAlg) makeDecision(decisions chan<- string) {
	curShards := a.h.shards.Load()
	entries := a.h.entries.Load()
	capacity := int64(cacheMaxSize)

	// CHM-style capacity check: items / maxSize >= 0.75
	loadRatio := float64(entries) / float64(capacity)
	if loadRatio < 0 {
		loadRatio = 0
	}

	decision := "HOLD"
	target := curShards

	underLoad := loadRatio >= chmLoadFactor

	if underLoad && curShards < int64(maxShards) {
		a.expandVotes++
		if a.expandVotes >= chmConfirmWindows {
			target = curShards * 2
			if target > int64(maxShards) {
				target = int64(maxShards)
			}
			decision = "EXPAND"
			a.expandVotes = 0
			// sizeCtl < 0: -(1 + nThreads) — CHM resize coordination
			a.sizeCtl.Store(-(1 + int64(a.helpingThreads.Load())))
		}
	} else if !underLoad && curShards > int64(minShards) {
		// CHM does NOT auto-shrink. Shrink only on explicit request.
		// This mirrors JDK8 CHM behaviour.
		decision = "HOLD"
		a.expandVotes = 0
	} else {
		a.expandVotes = 0
	}

	// Model bin-depth for treeify detection
	perBin := entries / curShards
	if perBin > 0 {
		for i := int64(0); i < curShards && i < 256; i++ {
			a.binDepths[i].Store(perBin)
		}
	}

	// Cooperative migration: simulate helping threads
	if decision == "EXPAND" {
		// Mark forwarding nodes (simulated via sync.Map)
		for i := int64(0); i < curShards; i++ {
			a.forwarding.Store(i, target)
		}
		// Cooperative: worker threads help transfer bins
		a.helpingThreads.Add(1)
		a.h.doResize(int(target))
		a.helpingThreads.Add(-1)

		// sizeCtl > 0: new threshold for next expansion
		a.sizeCtl.Store(int64(float64(capacity)*chmLoadFactor) * 2)
		// Clear forwarding markers
		for i := int64(0); i < curShards; i++ {
			a.forwarding.Delete(i)
		}
	}

	msg := fmt.Sprintf("CHM load=%.2f sizeCtl=%d help=%d sh=%d→%d %s",
		loadRatio, a.sizeCtl.Load(), a.helpingThreads.Load(),
		curShards, target, decision)
	select {
	case decisions <- msg:
	default:
	}
}
