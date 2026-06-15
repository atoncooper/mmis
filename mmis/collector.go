package mmis

import (
	"math"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/atoncooper/mmis/mcache"
	"github.com/atoncooper/mmis/monitor"
)

// StatsProvider supplies WindowStats for the decision engine.
type StatsProvider interface {
	GetLatestStats() WindowStats
}

// DefaultStatsProvider collects features by integrating:
//   - mcache.Cache (Len, IsRehashing, eviction policy)
//   - monitor.Monitor (CPU, memory, IO, network)
//   - an internal CacheObserver (hit rate, eviction rate, evicted-idle tracking)
//   - a PIDController for setpoint deviation
//   - an optional MRCCollector for miss-ratio curve data
type DefaultStatsProvider struct {
	cache *mcache.Cache
	mon   *monitor.Monitor
	pid   *PIDController
	mrc   *MRCCollector // optional MRC for capacity evaluation

	// Observer-driven counters (updated from cache callbacks)
	hits      atomic.Int64
	misses    atomic.Int64
	sets      atomic.Uint64
	evictions atomic.Int64
	evictIdle atomic.Int64 // cumulative idle nanos of evicted keys
	evictCnt  atomic.Uint64

	// Migration-active flag (set by executor, read by GetLatestStats).
	migrationActive atomic.Bool

	// Previous-state tracking for rate calculations
	prevKeys  int64
	prevHit   int64
	prevMiss  int64
	prevEvict int64
	prevSets  uint64

	// Smoothed memory-growth tracking.
	smoothedMemGrowth  float64
	lastMemRatio       float64
	lastMemUpdateTime  time.Time
	memRatioInitialized bool

	// Cached per-entry memory (expensive: triggers STW via ReadMemStats).
	// Refreshed at most every 5 seconds to avoid GC interference.
	cachedPerEntryMem  float64
	lastPerEntryMemAt  time.Time

	lastCollect time.Time
}

// SetMRC attaches an MRC collector for capacity-pressure signals.
func (p *DefaultStatsProvider) SetMRC(mrc *MRCCollector) {
	p.mrc = mrc
}

// Ensure DefaultStatsProvider satisfies StatsProvider.
var _ StatsProvider = (*DefaultStatsProvider)(nil)

// NewDefaultStatsProvider creates a provider wired to the given cache and monitor.
func NewDefaultStatsProvider(c *mcache.Cache, mon *monitor.Monitor, pid *PIDController) *DefaultStatsProvider {
	return &DefaultStatsProvider{
		cache:       c,
		mon:         mon,
		pid:         pid,
		lastCollect: time.Now(),
	}
}

// Observer returns a cache.Observer-compatible handle for tracking
// hit / miss / eviction events. The caller should inject this into
// the Cache via WithObserver. If another observer (e.g. infra.Infra)
// is already in use, compose them with a MultiObserver.
func (p *DefaultStatsProvider) Observer() mcache.CacheObserver {
	return &providerObserver{p: p}
}

// SetMigrationActive is called by the migration executor to inform the
// provider that a migration is in progress, so the scorecard can apply
// migration suppression.
func (p *DefaultStatsProvider) SetMigrationActive(active bool) {
	p.migrationActive.Store(active)
}

// IsMigrationActive reports whether a migration is currently running.
func (p *DefaultStatsProvider) IsMigrationActive() bool {
	return p.migrationActive.Load()
}

// GetLatestStats gathers all features into a WindowStats snapshot and
// updates internal rate-trackers.
func (p *DefaultStatsProvider) GetLatestStats() WindowStats {
	now := time.Now()
	dt := now.Sub(p.lastCollect).Seconds()
	if dt <= 0 {
		dt = 0.5
	}
	p.lastCollect = now

	stats := WindowStats{}

	// --- Capacity pressure ---
	currentKeys := int64(p.cache.Len())
	keyDelta := currentKeys - p.prevKeys
	p.prevKeys = currentKeys
	if keyDelta < 0 {
		keyDelta = 0
	}
	stats.KeysGrowthRate = float64(keyDelta) / dt

	// --- Per-entry memory (for overhead-aware scaling) ---
	if currentKeys > 0 && now.Sub(p.lastPerEntryMemAt) > 5*time.Second {
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			p.cachedPerEntryMem = float64(ms.Alloc) / float64(currentKeys)
			p.lastPerEntryMemAt = now
		}
		stats.PerEntryMemory = p.cachedPerEntryMem

	// --- Cache efficiency (from observer counters) ---
	h := p.hits.Load()
	m := p.misses.Load()
	totalAccess := h + m
	hDelta := h - p.prevHit
	mDelta := m - p.prevMiss
	totalDelta := hDelta + mDelta
	p.prevHit = h
	p.prevMiss = m

	if totalAccess > 0 {
		stats.HitRate = float64(h) / float64(totalAccess)
	}

	eCurr := p.evictions.Load()
	if dt > 0 {
		stats.EvictionsPerSec = float64(eCurr-p.prevEvict) / dt
	}
	p.prevEvict = eCurr

	// Avg evicted idle time
	evCnt := p.evictCnt.Load()
	if evCnt > 0 {
		stats.AvgEvictedIdle = float64(p.evictIdle.Load()) / float64(evCnt) / 1e9
	}

	// --- Access pattern ---
	s := p.sets.Load()
	sDelta := s - p.prevSets
	p.prevSets = s
	if totalDelta > 0 {
		stats.NewKeysRate = float64(sDelta) / float64(totalDelta)
	} else if sDelta > 0 {
		stats.NewKeysRate = 1.0
	}
	if s > 0 {
		reads := totalDelta - int64(sDelta)
		if reads > 0 {
			stats.ReadWriteRatio = float64(reads) / float64(sDelta)
		}
	}

	// --- Resource pressure (from monitor) ---
	snap, ok := p.mon.Latest()
	if ok {
		if snap.CPU != nil {
			stats.CPUUtil = snap.CPU.UsagePercent / 100
		}
		if snap.Memory != nil {
			newRatio := snap.Memory.UsedPercent / 100
			stats.MemUsageRatio = newRatio

			// Compute and carry forward memory growth rate.
			// When the monitor has not yet refreshed, persist the last known
			// rate so the scorecard sees a stable signal across consecutive
			// decision windows.
			if p.memRatioInitialized {
				elapsed := now.Sub(p.lastMemUpdateTime).Seconds()
				if math.Abs(newRatio-p.lastMemRatio) > 1e-9 && elapsed > 0 {
					p.smoothedMemGrowth = (newRatio - p.lastMemRatio) / elapsed
					p.lastMemRatio = newRatio
					p.lastMemUpdateTime = now
				}
			} else {
				p.lastMemRatio = newRatio
				p.lastMemUpdateTime = now
				p.memRatioInitialized = true
			}
			stats.MemGrowthRate = p.smoothedMemGrowth
		}
		// Disk I/O pressure: aggregate transfer rate relative to 100 MB/s
		var totalR, totalW float64
		for _, io := range snap.IO {
			totalR += io.ReadBytesRate
			totalW += io.WriteBytesRate
		}
		stats.DiskIOPressure = clamp01((totalR + totalW) / (100 * 1024 * 1024))
		// Network utilisation relative to 1 Gbps = 125 MB/s
		var totalTx, totalRx float64
		for _, net := range snap.Network {
			totalTx += net.SendRate
			totalRx += net.RecvRate
		}
		stats.NetUtil = clamp01((totalTx + totalRx) / (125 * 1024 * 1024))
	}

	// --- Migration state ---
	stats.RehashActive = p.cache.IsRehashing()
	stats.MigrationActive = p.migrationActive.Load()

	// --- Buffer pressure (defaults to 0; fill from real metrics when available) ---

	// --- Policy state ---
	switch p.cache.EvictionPolicy() {
	case "noop":
		stats.CurrentEvictionPolicy = PolicyNoop
	case "lru":
		stats.CurrentEvictionPolicy = PolicyLRU
	case "lfu":
		stats.CurrentEvictionPolicy = PolicyLFU
	}

	// PID setpoint deviation
	if p.pid != nil {
		stats.PIDSetpointDeviation = p.pid.Compute(stats.MemUsageRatio, dt)
	}

	// MRC capacity-pressure signals
	if p.mrc != nil {
		currentKeys := int64(p.cache.Len())
		stats.MRCTotalRefs = p.mrc.TotalRefs()
		stats.MRCMissRatio = p.mrc.MissRatio(int(currentKeys))
		stats.MRCMissRatioTrend = p.mrc.MissRatioTrend(int(currentKeys))
	}

	return stats
}

// providerObserver implements mcache.CacheObserver and feeds counters.
type providerObserver struct {
	p *DefaultStatsProvider
}

func (o *providerObserver) OnHit(key string)  { o.p.hits.Add(1) }
func (o *providerObserver) OnMiss(key string) { o.p.misses.Add(1) }
func (o *providerObserver) OnSet(key string)  { o.p.sets.Add(1) }
func (o *providerObserver) OnDel(key string)  {} // not used by scorecard
func (o *providerObserver) OnEvict(key string) {
	o.p.evictions.Add(1)
	o.p.evictCnt.Add(1)
}
func (o *providerObserver) OnRehashStart(oldShards, newShards int) {}
func (o *providerObserver) OnRehashDone()                           {}
