package main

import (
	"hash/fnv"
	"sync"
	"sync/atomic"

	"github.com/atoncooper/mmis/mcache"
)

// CukiMRC implements a compact online Miss Ratio Curve builder using a
// bounded hash table for reuse-distance tracking.
//
// Unlike SHARDS' spatial sampling, Cuki tracks individual keys in a
// fixed-size circular hash table.  When a key is re-accessed, the exact
// reuse distance (in logical clock ticks) is computed and binned.  The
// table uses FIFO replacement: new keys displace the oldest entry when
// the table is full, ensuring bounded O(C) memory where C is the table
// capacity (default 4096 entries).
//
// This approach gives more accurate MRCs for the "hot" key set at the
// cost of slightly higher per-access overhead (hash + table probe vs.
// hash + atomic in SHARDS).
//
//   Capacity = 4096 entries
//   Memory   ≈ 4096 × (8 + 8) = 64 KB for keys + clocks
//   Histogram ≈ 32 buckets × 8 bytes = 256 B (exponential bucketing)
//
// Reference
//
//	Cuki: lightweight reuse-distance tracking with compact hash tables
//	for online MRC construction in production caches.

const cukiTableSize = 32768           // hash table entries
const cukiHistBuckets = 32            // exponential buckets
const cukiInfiniteBucket = cukiHistBuckets - 1

// cukiEntry is a single slot in the reuse-distance tracking table.
// keyHash stores a partial hash (fnv 64-bit) for fast comparison.
// clock stores the last-access logical timestamp.
type cukiEntry struct {
	keyHash uint64
	clock   int64
}

// CukiMRC tracks per-key reuse distances in a bounded hash table.
type CukiMRC struct {
	table       []cukiEntry
	mu          sync.Mutex // protects table
	mask        uint64
	globalClock atomic.Int64
	hist        [cukiHistBuckets]atomic.Int64
	totalRefs   atomic.Int64
	insertCount atomic.Int64 // total inserts
}

// NewCukiMRC creates a Cuki MRC builder.  size is rounded up to the next
// power of two (max 65536).
func NewCukiMRC(size int) *CukiMRC {
	if size <= 0 {
		size = cukiTableSize
	}
	// Round up to power of two.
	n := uint64(1)
	for n < uint64(size) && n < 65536 {
		n <<= 1
	}
	return &CukiMRC{
		table: make([]cukiEntry, n),
		mask:  n - 1,
	}
}

// Ensure CukiMRC implements mcache.CacheObserver.
var _ mcache.CacheObserver = (*CukiMRC)(nil)

// --- CacheObserver (hot path) ---

func (c *CukiMRC) OnHit(key string)  { c.record(key) }
func (c *CukiMRC) OnMiss(key string) { c.record(key) }
func (c *CukiMRC) OnSet(key string)  { c.record(key) }
func (c *CukiMRC) OnDel(key string)  {}
func (c *CukiMRC) OnEvict(key string) {}
func (c *CukiMRC) OnRehashStart(_, _ int) {}
func (c *CukiMRC) OnRehashDone() {}

func (c *CukiMRC) record(key string) {
	h := fnv.New64a()
	h.Write([]byte(key))
	kh := h.Sum64()

	clock := c.globalClock.Add(1)
	c.totalRefs.Add(1)

	c.mu.Lock()
	// Linear-probe the hash table for this key.
	idx := kh & c.mask
	for i := uint64(0); i < 8; i++ { // limit probe chain to 8
		slot := (idx + i) & c.mask
		entry := &c.table[slot]
		if entry.keyHash == 0 {
			// Empty slot: claim it.
			entry.keyHash = kh
			entry.clock = clock
			c.insertCount.Add(1)
			c.mu.Unlock()
			return
		}
		if entry.keyHash == kh {
			// Key found: compute reuse distance.
			old := entry.clock
			entry.clock = clock
			c.mu.Unlock()
			if old > 0 {
				rd := int(clock - old)
				if rd > 0 {
					c.recordRD(rd)
				}
			}
			return
		}
	}
	// Probe limit exceeded: replace the starting slot (FIFO-ish).
	c.table[idx].keyHash = kh
	c.table[idx].clock = clock
	c.insertCount.Add(1)
	c.mu.Unlock()
}

// recordRD bins a reuse distance into exponential histogram buckets.
func (c *CukiMRC) recordRD(rd int) {
	bucket := 0
	v := rd
	for v > 1 && bucket < cukiInfiniteBucket {
		v >>= 1
		bucket++
	}
	c.hist[bucket].Add(1)
}

// --- MRC Query (cold path) ---

// MissRatio estimates the miss ratio at the given cache size.
//
// MRC(i) = P(reuse_distance > i)
//        = sum_{b: 2^b > i} hist[b] / total_refs
func (c *CukiMRC) MissRatio(cacheSize int) float64 {
	total := c.totalRefs.Load()
	if total == 0 {
		return 0
	}
	var missCount int64
	for b := cukiHistBuckets - 1; b >= 0; b-- {
		bucketUpper := 1 << b
		if cacheSize < bucketUpper {
			missCount += c.hist[b].Load()
		} else if b+1 < cukiHistBuckets {
			lower := 1 << b
			upper := 1 << (b + 1)
			if cacheSize < upper {
				frac := float64(upper-cacheSize) / float64(upper-lower)
				missCount += int64(float64(c.hist[b].Load()) * frac)
			}
		}
	}
	return float64(missCount) / float64(total)
}

// OptimalSize finds the smallest cache size achieving the target miss ratio.
func (c *CukiMRC) OptimalSize(targetMissRatio float64, maxSize int) int {
	if maxSize <= 0 {
		maxSize = 100000
	}
	lo, hi := 1, maxSize
	best := maxSize
	for lo <= hi {
		mid := (lo + hi) / 2
		if c.MissRatio(mid) <= targetMissRatio {
			best = mid
			hi = mid - 1
		} else {
			lo = mid + 1
		}
	}
	return best
}

// MissRatioImprovement returns relative improvement from fromSize to toSize.
func (c *CukiMRC) MissRatioImprovement(fromSize, toSize int) float64 {
	mrFrom := c.MissRatio(fromSize)
	mrTo := c.MissRatio(toSize)
	if mrFrom <= 0 {
		return 0
	}
	return (mrFrom - mrTo) / mrFrom
}

// TotalRefs returns the total number of accesses recorded.
func (c *CukiMRC) TotalRefs() int64 { return c.totalRefs.Load() }

// TableFill returns the fraction of hash table slots in use.
func (c *CukiMRC) TableFill() float64 {
	c.mu.Lock()
	filled := 0
	for i := range c.table {
		if c.table[i].keyHash != 0 {
			filled++
		}
	}
	c.mu.Unlock()
	return float64(filled) / float64(len(c.table))
}

// Reset clears all counters in place.
func (c *CukiMRC) Reset() {
	c.globalClock.Store(0)
	c.totalRefs.Store(0)
	c.insertCount.Store(0)
	for i := range c.hist {
		c.hist[i].Store(0)
	}
	c.mu.Lock()
	for i := range c.table {
		c.table[i] = cukiEntry{}
	}
	c.mu.Unlock()
}
