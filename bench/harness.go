package main

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/atoncooper/mmis/mcache"
	"github.com/atoncooper/mmis/monitor"
)

type algHarness struct {
	cache      *mcache.Cache
	mon        *monitor.Monitor
	entries    atomic.Int64
	shards     atomic.Int64
	ops        atomic.Int64
	cancel     context.CancelFunc
	latencies  []int64
	latMu      sync.Mutex
	latCounter atomic.Int64 // for 1% sampling
}

func newAlgHarness(shards int) *algHarness {
	return newAlgHarnessWithSize(shards, cacheMaxSize)
}

func newAlgHarnessWithSize(shards, maxSize int) *algHarness {
	h := &algHarness{}
	opts := mcache.NewOptions().WithShards(shards).WithMaxSize(maxSize).
		WithEvictionPolicy("lru").WithRehasher("incremental")
	c, _ := mcache.New(opts)
	h.cache = c
	h.mon = monitor.New(monitor.NewOptions().WithInterval(monInterval).
		WithCapacity(120).WithCollectors(monitor.NewRuntime(), monitor.NewProc()))
	h.mon.Start()
	return h
}

func (h *algHarness) stop() {
	if h.cancel != nil { h.cancel() }
	if h.mon != nil { h.mon.Stop() }
	h.cache.Close()
}
func (h *algHarness) sample() {
	h.entries.Store(int64(h.cache.Len()))
	h.shards.Store(int64(h.cache.ShardCount()))
}
func (h *algHarness) doResize(target int) (time.Duration, error) {
	t0 := time.Now()
	err := h.cache.Resize(target)
	return time.Since(t0), err
}
func (h *algHarness) recordLat(ns int64) {
	// Sample 1% of operations to avoid lock contention on the hot path.
	if h.latCounter.Add(1)%100 != 0 {
		return
	}
	h.latMu.Lock()
	h.latencies = append(h.latencies, ns)
	h.latMu.Unlock()
}

// latStats returns p50, p99, p999 in microseconds plus a histogram.
func (h *algHarness) latStats() (p50, p99, p999 float64, hist []int) {
	h.latMu.Lock()
	lats := make([]int64, len(h.latencies))
	copy(lats, h.latencies)
	h.latMu.Unlock()
	if len(lats) == 0 {
		return 0, 0, 0, nil
	}
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	p50 = float64(lats[len(lats)*50/100]) / 1e3
	p99 = float64(lats[len(lats)*99/100]) / 1e3
	p999 = float64(lats[len(lats)*999/1000]) / 1e3

	// Histogram buckets in µs
	bounds := []float64{10, 50, 100, 500, 1000, 5000, 10000, 50000}
	hist = make([]int, len(bounds)+1)
	for _, ns := range lats {
		us := float64(ns) / 1e3
		placed := false
		for i, b := range bounds {
			if us <= b {
				hist[i]++
				placed = true
				break
			}
		}
		if !placed {
			hist[len(bounds)]++
		}
	}
	return
}
func (h *algHarness) clearLat() {
	h.latMu.Lock()
	h.latencies = h.latencies[:0]
	h.latMu.Unlock()
}

func runZipfLoad(h *algHarness, n int, stop <-chan struct{}, wg *sync.WaitGroup) {
	runZipfLoadWithKeyRange(h, n, keySpace, stop, wg)
}

func runZipfLoadWithKeyRange(h *algHarness, n, keyRange int, stop <-chan struct{}, wg *sync.WaitGroup) {
	if keyRange <= 0 {
		keyRange = keySpace
	}
	for g := 0; g < n; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(gid) + time.Now().UnixNano()))
			zf := rand.NewZipf(rng, zipfA, 1, uint64(keyRange-1))
			for {
				select { case <-stop: return; default: }
				t0 := time.Now()
				h.cache.Set(genKey(int(zf.Uint64())), genVal(rng), 0)
				h.recordLat(time.Since(t0).Nanoseconds())
				h.ops.Add(1)
			}
		}(g)
	}
}

// runReadHeavyLoad runs pure-GET workers against a small key range.
// Used by S10 LOW phases: zero eviction pressure + high hit rate opens the
// shrink gate, leaving cooldown as the sole barrier to oscillation.
func runReadHeavyLoad(h *algHarness, n, keyRange int, stop <-chan struct{}, wg *sync.WaitGroup) {
	if keyRange <= 0 {
		keyRange = keySpace
	}
	for g := 0; g < n; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(gid) + time.Now().UnixNano()))
			zf := rand.NewZipf(rng, zipfA, 1, uint64(keyRange-1))
			for {
				select {
				case <-stop:
					return
				default:
				}
				key := genKey(int(zf.Uint64()))
				t0 := time.Now()
				h.cache.Get(key)
				h.recordLat(time.Since(t0).Nanoseconds())
				h.ops.Add(1)
			}
		}(g)
	}
}

func meanStddev(vals []float64) (mean, stddev float64) {
	if len(vals) == 0 {
		return 0, 0
	}
	for _, v := range vals {
		mean += v
	}
	mean /= float64(len(vals))
	if len(vals) < 2 {
		return mean, 0
	}
	for _, v := range vals {
		d := v - mean
		stddev += d * d
	}
	stddev = math.Sqrt(stddev / float64(len(vals)-1))
	return
}

func ci95(stddev float64, n int) float64 {
	if n < 2 {
		return 0
	}
	return 1.96 * stddev / math.Sqrt(float64(n))
}

func meanInt(vals []int) float64 {
	if len(vals) == 0 {
		return 0
	}
	var sum int
	for _, v := range vals {
		sum += v
	}
	return float64(sum) / float64(len(vals))
}

func meanInt64(vals []int64) float64 {
	if len(vals) == 0 {
		return 0
	}
	var sum int64
	for _, v := range vals {
		sum += v
	}
	return float64(sum) / float64(len(vals))
}

func fmtMeanCI(mean, ci float64, digits int) string {
	return fmt.Sprintf("%.*f±%.*f", digits, mean, digits, ci)
}

// waitRehash polls until migration completes or timeout is reached.
// Polls at 1ms intervals for accurate wall-time measurement.
func waitRehash(c *mcache.Cache, timeout time.Duration) time.Duration {
	t0 := time.Now()
	deadline := t0.Add(timeout)
	for c.IsRehashing() {
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(1 * time.Millisecond)
	}
	return time.Since(t0)
}

// ══════════════════════════════════════════════════════════════════════════════
// Safe Algorithm Shutdown
// ══════════════════════════════════════════════════════════════════════════════

// algCleanup manages a safe shutdown sequence for an algorithm.
// It ensures the aggregate goroutine has exited before the decisions channel
// is closed, preventing "send on closed channel" panics.
type algCleanup struct {
	cancel  context.CancelFunc
	algDone chan struct{} // closed when alg.Run returns
}

// startAlgSafe starts an algorithm with coordinated shutdown.
// Returns a cleanup handle.  Call cleanup() to stop the algorithm
// safely and drain the decisions channel.
func startAlgSafe(
	alg interface{ Run(context.Context, chan<- string) },
	decisions chan string,
) (*algCleanup, context.Context) {
	ctx, cancel := context.WithCancel(context.Background())
	algDone := make(chan struct{})
	go func() {
		defer close(algDone)
		alg.Run(ctx, decisions)
	}()
	return &algCleanup{cancel: cancel, algDone: algDone}, ctx
}

// stopAndDrain cancels the algorithm context, waits for Run to exit,
// then closes the decisions channel and drains remaining messages
// into the provided log slice.
func (c *algCleanup) stopAndDrain(decisions chan string, log *[]string) {
	c.cancel()
	<-c.algDone // wait for alg.Run to return
	close(decisions)
	for m := range decisions {
		*log = append(*log, m)
	}
}

// stopOnly cancels and waits for exit, then closes the channel.
// Use when you don't need to collect remaining messages.
func (c *algCleanup) stopOnly(decisions chan string) {
	c.cancel()
	<-c.algDone
	close(decisions)
}

// ══════════════════════════════════════════════════════════════════════════════
// Algorithms
// ══════════════════════════════════════════════════════════════════════════════

func runAlg(alg interface{}, ctx context.Context, ch chan<- string) {
	switch a := alg.(type) {
	case *staticAlg:      a.Run(ctx, ch)
	case *loadFactorAlg: a.Run(ctx, ch)
	case *naiveAlg:       a.Run(ctx, ch)
	case *cooldownOnlyAlg: a.Run(ctx, ch)
	case *mbrAlg:         a.Run(ctx, ch)
	}
}
