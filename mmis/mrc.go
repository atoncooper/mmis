package mmis

import (
	"hash/fnv"
	"sync/atomic"
)

// MRCCollector implements spatial-sampling-based Miss Ratio Curve construction
// following Waldspurger et al.'s SHARDS framework (ACM TOS, 2017).
//
// It divides the key space into K fixed sampling units via hashing. Each unit
// tracks the last logical-clock timestamp when any key hashing to that unit
// was accessed. The reuse distance of a sample is approximated as the number
// of distinct samples accessed between two consecutive accesses to the same
// unit, yielding a compact MRC with O(K) memory.
//
// Hot-path cost: one FNV hash + two atomic operations per cache access.

const (
	mrcK             = 65536 // sampling units
	mrcHistBuckets   = 32    // exponential buckets: 2^0 .. 2^31
	mrcInfiniteBucket = mrcHistBuckets - 1
)

// MRCCollector builds a miss-ratio curve from observed key accesses.
// It implements mcache.CacheObserver for zero-overhead hot-path recording.
type MRCCollector struct {
	k           int
	lastClock   []atomic.Int64
	globalClock atomic.Int64
	hist        [mrcHistBuckets]atomic.Int64
	totalRefs   atomic.Int64

	// Trend tracking: previous miss-ratio for delta computation.
	prevMissRatio atomic.Value // float64
}

// NewMRCCollector creates an MRC collector with K sampling units.
func NewMRCCollector(k int) *MRCCollector {
	if k <= 0 {
		k = mrcK
	}
	m := &MRCCollector{
		k:         k,
		lastClock: make([]atomic.Int64, k),
	}
	m.prevMissRatio.Store(float64(0))
	return m
}

// --- CacheObserver (hot path) ---

func (m *MRCCollector) OnHit(key string)  { m.record(key) }
func (m *MRCCollector) OnMiss(key string) { m.record(key) }
func (m *MRCCollector) OnSet(key string)  { m.record(key) }
func (m *MRCCollector) OnDel(key string)  {}
func (m *MRCCollector) OnEvict(key string) {}
func (m *MRCCollector) OnRehashStart(_, _ int) {}
func (m *MRCCollector) OnRehashDone() {}

func (m *MRCCollector) record(key string) {
	h := fnv.New64a()
	h.Write([]byte(key))
	sample := int(h.Sum64() % uint64(m.k))

	clock := m.globalClock.Add(1)
	old := m.lastClock[sample].Swap(clock)

	if old > 0 {
		rd := int(clock - old)
		if rd <= 0 {
			rd = 1
		}
		m.recordRD(rd)
	}
	m.totalRefs.Add(1)
}

func (m *MRCCollector) recordRD(rd int) {
	bucket := 0
	v := rd
	for v > 1 && bucket < mrcInfiniteBucket {
		v >>= 1
		bucket++
	}
	m.hist[bucket].Add(1)
}

// --- MRC queries (cold path, called from decision loop) ---

// MissRatio estimates the miss ratio if the cache held cacheSize entries.
func (m *MRCCollector) MissRatio(cacheSize int) float64 {
	total := m.totalRefs.Load()
	if total == 0 {
		return 0
	}
	var missCount int64
	for b := mrcHistBuckets - 1; b >= 0; b-- {
		bucketUpper := 1 << b
		if cacheSize < bucketUpper {
			missCount += m.hist[b].Load()
		} else if b+1 < mrcHistBuckets {
			lower := 1 << b
			upper := 1 << (b + 1)
			if cacheSize < upper {
				frac := float64(upper-cacheSize) / float64(upper-lower)
				missCount += int64(float64(m.hist[b].Load()) * frac)
			}
		}
	}
	return float64(missCount) / float64(total)
}

// MissRatioTrend returns the change in miss ratio since last call (positive = worsening).
func (m *MRCCollector) MissRatioTrend(cacheSize int) float64 {
	current := m.MissRatio(cacheSize)
	prev := m.prevMissRatio.Load().(float64)
	m.prevMissRatio.Store(current)
	return current - prev
}

// TotalRefs returns the total number of accesses recorded.
func (m *MRCCollector) TotalRefs() int64 { return m.totalRefs.Load() }
