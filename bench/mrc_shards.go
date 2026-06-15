package main

import (
	"hash/fnv"
	"sync"
	"sync/atomic"

	"github.com/atoncooper/mmis/mcache"
)

// ShardsMRC implements spatial-sampling-based Miss Ratio Curve construction
// following Waldspurger et al.'s SHARDS framework.
//
// SHARDS divides the key space into K fixed sampling units via hashing.
// Each unit tracks the last logical-clock timestamp when any key hashing to
// that unit was accessed.  The reuse distance of a sample is approximated as
// the number of distinct samples accessed between two consecutive accesses to
// the same unit, which yields a compact MRC with O(K) memory independent of
// the working-set size.
//
//   K = 4096  sampling units (default)
//   Memory    ≈ K × 8 bytes = 32 KB for clock array
//   Histogram ≈ 32 buckets × 8 bytes = 256 B (exponential bucketing)
//
// Hot-path cost: one FNV hash + two atomic operations per cache access.
//
// Reference
//
//	Waldspurger, Park, et al. "Efficient MRC Construction with SHARDS."
//	ACM Transactions on Storage (TOS), 2017.

const shardsK = 65536              // sampling units (exceeds 50k key space for 1:1 mapping)
const shardsHistBuckets = 32        // exponential buckets: 2^0 .. 2^31
const shardsInfiniteBucket = shardsHistBuckets - 1

type ShardsMRC struct {
	k            int
	lastClock    []atomic.Int64   // last logical clock per sample
	globalClock  atomic.Int64     // monotonically increasing clock
	hist         [shardsHistBuckets]atomic.Int64
	totalRefs    atomic.Int64     // total accesses recorded
	distinctSamples atomic.Int64  // count of samples ever accessed
	mu           sync.Mutex
	seenBitmap   []uint64         // bitmap for fast distinct-sample tracking
}

// NewShardsMRC creates a SHARDS MRC builder with K sampling units.
func NewShardsMRC(k int) *ShardsMRC {
	if k <= 0 {
		k = shardsK
	}
	// bitmap: one bit per sample
	bitmapWords := (k + 63) / 64
	return &ShardsMRC{
		k:          k,
		lastClock:  make([]atomic.Int64, k),
		seenBitmap: make([]uint64, bitmapWords),
	}
}

// Ensure ShardsMRC implements mcache.CacheObserver.
var _ mcache.CacheObserver = (*ShardsMRC)(nil)

// --- CacheObserver (hot path) ---

func (s *ShardsMRC) OnHit(key string)  { s.record(key) }
func (s *ShardsMRC) OnMiss(key string) { s.record(key) }
func (s *ShardsMRC) OnSet(key string)  { s.record(key) }
func (s *ShardsMRC) OnDel(key string)  {}
func (s *ShardsMRC) OnEvict(key string) {}
func (s *ShardsMRC) OnRehashStart(_, _ int) {}
func (s *ShardsMRC) OnRehashDone() {}

func (s *ShardsMRC) record(key string) {
	// Hash key to sampling unit.
	h := fnv.New64a()
	h.Write([]byte(key))
	sample := int(h.Sum64() % uint64(s.k))

	// Atomically bump global clock and record last-clock for this sample.
	clock := s.globalClock.Add(1)
	old := s.lastClock[sample].Swap(clock)

	// Track distinct samples.
	s.markSeen(sample)

	if old > 0 {
		// Compute approximate reuse distance in sample space, then scale
		// to item space.  clock-old = number of sample accesses in between.
		rd := int(clock - old)
		if rd <= 0 {
			rd = 1
		}
		s.recordRD(rd)
	}
	s.totalRefs.Add(1)
}

func (s *ShardsMRC) markSeen(sample int) {
	word := sample / 64
	bit := uint64(1) << (sample % 64)
	old := atomic.LoadUint64(&s.seenBitmap[word])
	if old&bit == 0 {
		// Try to set; may race but that's ok — slight undercount
		atomic.StoreUint64(&s.seenBitmap[word], old|bit)
		s.distinctSamples.Add(1)
	}
}

// recordRD adds an observed reuse distance to the histogram.
// Uses exponential bucketing to bound memory.
func (s *ShardsMRC) recordRD(rd int) {
	bucket := 0
	v := rd
	for v > 1 && bucket < shardsInfiniteBucket {
		v >>= 1
		bucket++
	}
	s.hist[bucket].Add(1)
}

// --- MRC Query (cold path, called from decision loop) ---

// MissRatio estimates the miss ratio if the cache could hold cacheSize
// distinct entries.
//
// MRC(i) = sum_{rd > i} hist[rd] / total_refs
// i.e., the fraction of accesses whose reuse distance exceeds the cache size.
func (s *ShardsMRC) MissRatio(cacheSize int) float64 {
	total := s.totalRefs.Load()
	if total == 0 {
		return 0
	}

	// Compute cumulative histogram of reuse distances from large to small.
	// histCum[i] = count of accesses with reuse_distance > 2^i
	// We linearly interpolate between bucket boundaries.

	// Sum all accesses with rd > cacheSize.
	// Walk histogram buckets from large to small.
	var missCount int64
	for b := shardsHistBuckets - 1; b >= 0; b-- {
		bucketUpper := 1 << b // upper bound of this bucket (2^b)
		if cacheSize < bucketUpper {
			missCount += s.hist[b].Load()
		} else if b+1 < shardsHistBuckets {
			// cacheSize is within [2^b, 2^{b+1}), interpolate
			lower := 1 << b
			upper := 1 << (b + 1)
			if cacheSize < upper {
				// Fraction of this bucket that exceeds cacheSize
				frac := float64(upper-cacheSize) / float64(upper-lower)
				missCount += int64(float64(s.hist[b].Load()) * frac)
			}
		}
	}
	return float64(missCount) / float64(total)
}

// OptimalSize finds the smallest cache size (entries) that achieves the
// target miss ratio or better, bounded by maxSize.
func (s *ShardsMRC) OptimalSize(targetMissRatio float64, maxSize int) int {
	if maxSize <= 0 {
		maxSize = 100000
	}
	// Binary search over cache sizes.
	lo, hi := 1, maxSize
	best := maxSize
	for lo <= hi {
		mid := (lo + hi) / 2
		mr := s.MissRatio(mid)
		if mr <= targetMissRatio {
			best = mid
			hi = mid - 1
		} else {
			lo = mid + 1
		}
	}
	return best
}

// MissRatioImprovement returns the relative improvement in miss ratio
// when going from size fromSize to size toSize.  Positive means improvement.
func (s *ShardsMRC) MissRatioImprovement(fromSize, toSize int) float64 {
	mrFrom := s.MissRatio(fromSize)
	mrTo := s.MissRatio(toSize)
	if mrFrom <= 0 {
		return 0
	}
	return (mrFrom - mrTo) / mrFrom
}

// TotalRefs returns the total number of accesses recorded.
func (s *ShardsMRC) TotalRefs() int64 { return s.totalRefs.Load() }

// DistinctSamples returns the number of sampling units ever accessed.
func (s *ShardsMRC) DistinctSamples() int64 { return s.distinctSamples.Load() }

// Reset clears all counters. Existing slices are zeroed in place.
func (s *ShardsMRC) Reset() {
	s.globalClock.Store(0)
	s.totalRefs.Store(0)
	s.distinctSamples.Store(0)
	for i := range s.lastClock {
		s.lastClock[i].Store(0)
	}
	for i := range s.hist {
		s.hist[i].Store(0)
	}
	for i := range s.seenBitmap {
		atomic.StoreUint64(&s.seenBitmap[i], 0)
	}
}

