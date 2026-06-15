// Standard YCSB Workloads — In-Process Implementation
// =====================================================
//
// Implements the six standard Yahoo! Cloud Serving Benchmark (YCSB) workloads
// (A–F) as specified in "Benchmarking Cloud Serving Systems with YCSB"
// (Cooper et al., SOCC 2010).  All workloads run in-process against mcache.Cache
// so that shard-count adaptation strategies are compared under identical cache
// engine conditions, isolating the policy variable.
//
// YCSB Workload Summary
// ---------------------
//   A — Update heavy      50% read, 50% update            zipfian distribution
//   B — Read mostly        95% read,  5% update            zipfian distribution
//   C — Read only         100% read                        zipfian distribution
//   D — Read latest        95% read,  5% insert            latest distribution
//   E — Short ranges       95% scan,  5% insert            zipfian distribution
//   F — Read-modify-write  50% read, 50% read-modify-write zipfian distribution
//
// Data Model
// ----------
// YCSB records contain <fieldcount> fields (default 10), each field being
// <fieldlength> bytes (default 100) of random data.  Fields are named
// field0..fieldN.  Since mcache is a flat key-value store, each record is
// serialized into a single value blob using length-prefixed concatenation.
// This is equivalent to how Redis-string YCSB bindings operate.
//
// Key Naming
// ----------
// Keys follow YCSB convention:  user<zero-padded-id>
// e.g., user0000001, user0001000
//
// Distribution Notes
// ------------------
//   zipfian  — ScrambledZipfian (YCSB default): Zipf-distributed key nums,
//              then hashed so hot items are scattered across the key space.
//              This is the standard YCSB request distribution.
//   uniform  — Uniform random over [0, recordCount).
//   latest   — Zipfian over [max(insertStart, latestInsertedKey-shift, 0),
//              latestInsertedKey], simulating temporal locality.

package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// ══════════════════════════════════════════════════════════════════════════════
// YCSB Workload Definitions
// ══════════════════════════════════════════════════════════════════════════════

// YCSBWorkloadSpec defines a standard YCSB workload.
type YCSBWorkloadSpec struct {
	Name             string
	ReadProportion   float64
	UpdateProportion float64
	InsertProportion float64
	ScanProportion   float64
	RMWProportion    float64
	RequestDist      string // "zipfian" | "uniform" | "latest"
	ScanLength       int
	InsertStart      int64 // key number where inserts start (must be >= recordCount)
}

// Standard YCSB workloads (Cooper et al., SOCC 2010).
var (
	YCSBWorkloadA = YCSBWorkloadSpec{
		Name: "workloada", ReadProportion: 0.50, UpdateProportion: 0.50,
		InsertProportion: 0, ScanProportion: 0, RMWProportion: 0,
		RequestDist: "zipfian", ScanLength: 100, InsertStart: 0,
	}
	YCSBWorkloadB = YCSBWorkloadSpec{
		Name: "workloadb", ReadProportion: 0.95, UpdateProportion: 0.05,
		InsertProportion: 0, ScanProportion: 0, RMWProportion: 0,
		RequestDist: "zipfian", ScanLength: 100, InsertStart: 0,
	}
	YCSBWorkloadC = YCSBWorkloadSpec{
		Name: "workloadc", ReadProportion: 1.0, UpdateProportion: 0,
		InsertProportion: 0, ScanProportion: 0, RMWProportion: 0,
		RequestDist: "zipfian", ScanLength: 100, InsertStart: 0,
	}
	YCSBWorkloadD = YCSBWorkloadSpec{
		Name: "workloadd", ReadProportion: 0.95, UpdateProportion: 0,
		InsertProportion: 0.05, ScanProportion: 0, RMWProportion: 0,
		RequestDist: "latest", ScanLength: 100, InsertStart: 0,
	}
	YCSBWorkloadE = YCSBWorkloadSpec{
		Name: "workloade", ReadProportion: 0, UpdateProportion: 0,
		InsertProportion: 0.05, ScanProportion: 0.95, RMWProportion: 0,
		RequestDist: "zipfian", ScanLength: 100, InsertStart: 0,
	}
	YCSBWorkloadF = YCSBWorkloadSpec{
		Name: "workloadf", ReadProportion: 0.50, UpdateProportion: 0,
		InsertProportion: 0, ScanProportion: 0, RMWProportion: 0.50,
		RequestDist: "zipfian", ScanLength: 100, InsertStart: 0,
	}
)

// ByName returns a YCSB workload spec by name (e.g., "workloada").
func YCSBName(name string) YCSBWorkloadSpec {
	switch name {
	case "workloada", "ycsb-a", "a":
		return YCSBWorkloadA
	case "workloadb", "ycsb-b", "b":
		return YCSBWorkloadB
	case "workloadc", "ycsb-c", "c":
		return YCSBWorkloadC
	case "workloadd", "ycsb-d", "d":
		return YCSBWorkloadD
	case "workloade", "ycsb-e", "e":
		return YCSBWorkloadE
	case "workloadf", "ycsb-f", "f":
		return YCSBWorkloadF
	default:
		return YCSBWorkloadA
	}
}

// ══════════════════════════════════════════════════════════════════════════════
// YCSB Data Model
// ══════════════════════════════════════════════════════════════════════════════

// YCSBConfig controls the data model and scaling parameters.
type YCSBConfig struct {
	FieldCount  int64 // number of fields per record (YCSB default: 10)
	FieldLength int64 // bytes per field (YCSB default: 100)
	RecordCount int64 // number of records to load
	OpCount     int64 // number of operations to run
	ScanLength  int   // max records to scan (YCSB default: 100)
	InsertStart int64 // key number where inserts start
	OrderedKeys bool  // use sequential (ordered) keys instead of hashed
}

// DefaultYCSBConfig returns the standard YCSB configuration.
func DefaultYCSBConfig() YCSBConfig {
	return YCSBConfig{
		FieldCount:  10,
		FieldLength: 100,
		RecordCount: 20000,
		OpCount:     100000,
		ScanLength:  100,
		InsertStart: 1000000, // far beyond record range to avoid collisions
	}
}

// ycsbKey generates a YCSB-standard key: user<zero-padded-num>.
func ycsbKey(keyNum int64) string {
	// YCSB uses zero-padded keys: user0000001 ... user0001000
	return fmt.Sprintf("user%010d", keyNum)
}

// hashKey hashes a key number to scramble the ordering.
// This implements YCSB's "hashed" insert order,
// equivalent to ScrambledZipfian's hash step.
func hashKey(keyNum int64) int64 {
	h := fnv.New64a()
	binary.Write(h, binary.BigEndian, keyNum)
	return int64(h.Sum64() & 0x7FFFFFFFFFFFFFFF)
}

// zeroPadding returns the number of zero-padding digits needed.
func zeroPadding(recordCount int64) int {
	if recordCount <= 0 {
		return 10
	}
	return int(math.Ceil(math.Log10(float64(recordCount + 1))))
}

// ══════════════════════════════════════════════════════════════════════════════
// Record Serialization (KV-store encoding of field-based records)
// ══════════════════════════════════════════════════════════════════════════════
//
// Layout: [2 bytes: fieldCount][for each field: 2 bytes nameLen | name | 4 bytes valLen | val]
// This allows field-level read/update without full deserialization.

func serializeRecord(fields map[string][]byte) []byte {
	size := 2 // fieldCount
	for name, val := range fields {
		size += 2 + len(name) + 4 + len(val)
	}
	buf := make([]byte, size)
	off := 0
	binary.BigEndian.PutUint16(buf[off:], uint16(len(fields)))
	off += 2
	// Sort field names for deterministic serialization
	names := make([]string, 0, len(fields))
	for n := range fields {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, name := range names {
		val := fields[name]
		binary.BigEndian.PutUint16(buf[off:], uint16(len(name)))
		off += 2
		copy(buf[off:], name)
		off += len(name)
		binary.BigEndian.PutUint32(buf[off:], uint32(len(val)))
		off += 4
		copy(buf[off:], val)
		off += len(val)
	}
	return buf
}

func deserializeRecord(data []byte) map[string][]byte {
	if len(data) < 2 {
		return nil
	}
	off := 0
	nFields := int(binary.BigEndian.Uint16(data[off:]))
	off += 2
	fields := make(map[string][]byte, nFields)
	for i := 0; i < nFields && off+2 <= len(data); i++ {
		nLen := int(binary.BigEndian.Uint16(data[off:]))
		off += 2
		if off+nLen > len(data) {
			break
		}
		name := string(data[off : off+nLen])
		off += nLen
		if off+4 > len(data) {
			break
		}
		vLen := int(binary.BigEndian.Uint32(data[off:]))
		off += 4
		if off+vLen > len(data) {
			break
		}
		fields[name] = data[off : off+vLen]
		off += vLen
	}
	return fields
}

// buildRecord creates a new YCSB record with random field values.
func buildRecord(rng *rand.Rand, cfg YCSBConfig) map[string][]byte {
	fields := make(map[string][]byte, cfg.FieldCount)
	for i := int64(0); i < cfg.FieldCount; i++ {
		name := fmt.Sprintf("field%d", i)
		val := make([]byte, cfg.FieldLength)
		for j := range val {
			val[j] = byte(rng.Intn(256))
		}
		fields[name] = val
	}
	return fields
}

// buildRecordDeterministic creates a record where field values depend on the key.
// This enables data integrity checking (YCSB's dataintegrity=true mode).
func buildRecordDeterministic(rng *rand.Rand, key string, cfg YCSBConfig) map[string][]byte {
	fields := make(map[string][]byte, cfg.FieldCount)
	h := fnv.New64a()
	h.Write([]byte(key))
	base := h.Sum64()
	for i := int64(0); i < cfg.FieldCount; i++ {
		name := fmt.Sprintf("field%d", i)
		val := make([]byte, cfg.FieldLength)
		hr := fnv.New64a()
		binary.Write(hr, binary.BigEndian, base+uint64(i))
		seed := hr.Sum64()
		localRng := rand.New(rand.NewSource(int64(seed)))
		for j := range val {
			val[j] = byte(localRng.Intn(256))
		}
		_ = rng
		fields[name] = val
	}
	return fields
}

// ══════════════════════════════════════════════════════════════════════════════
// Key Distribution Generators
// ══════════════════════════════════════════════════════════════════════════════

// ycsbKeyChooser picks keys according to a request distribution.
type ycsbKeyChooser interface {
	// Next returns the next key number (not yet hashed/scrambled).
	Next(rng *rand.Rand) int64
}

// zipfianChooser implements ScrambledZipfian (YCSB default).
type zipfianChooser struct {
	itemCnt uint64
	alpha   float64 // 1/(1-theta), precomputed
	nPow    float64 // N^(1-theta), precomputed
}

func newZipfianChooser(items int64) *zipfianChooser {
	theta := 0.99
	n := float64(items)
	return &zipfianChooser{
		itemCnt: uint64(items),
		alpha:   1.0 / (1.0 - theta),
		nPow:    math.Pow(n, 1.0-theta),
	}
}

func (z *zipfianChooser) Next(rng *rand.Rand) int64 {
	raw := zipfianSample(rng, z.itemCnt, z.alpha, z.nPow)
	return hashKey(int64(raw)) % int64(z.itemCnt)
}

// zipfianSample generates a Zipfian-distributed value in [0, n) using inverse
// transform sampling.  alpha = 1/(1-theta), nPow = n^(1-theta).
func zipfianSample(rng *rand.Rand, n uint64, alpha, nPow float64) uint64 {
	if n <= 1 {
		return 0
	}
	u := rng.Float64()
	x := math.Pow(1.0+u*(nPow-1.0), alpha)
	return uint64(x) - 1
}

// uniformChooser picks keys uniformly at random.
type uniformChooser struct {
	items int64
}

func newUniformChooser(items int64) *uniformChooser {
	return &uniformChooser{items: items}
}

func (u *uniformChooser) Next(rng *rand.Rand) int64 {
	return rng.Int63n(u.items)
}

// latestChooser biases toward recently-inserted keys (YCSB-D).
type latestChooser struct {
	insertStart    atomic.Int64
	latestInserted atomic.Int64
	shift          int64
}

func newLatestChooser(insertStart int64) *latestChooser {
	l := &latestChooser{shift: 1000}
	l.insertStart.Store(insertStart)
	l.latestInserted.Store(insertStart - 1)
	return l
}

func (l *latestChooser) recordInsert(keyNum int64) {
	for {
		cur := l.latestInserted.Load()
		if keyNum <= cur {
			return
		}
		if l.latestInserted.CompareAndSwap(cur, keyNum) {
			return
		}
	}
}

func (l *latestChooser) Next(rng *rand.Rand) int64 {
	latest := l.latestInserted.Load()
	start := l.insertStart.Load()
	low := latest - l.shift
	if low < start {
		low = start
	}
	if low >= latest {
		low = latest
	}
	range_ := latest - low + 1
	if range_ <= 0 {
		return latest
	}
	// Zipfian within the "latest window"; theta=0.99 matches YCSB convention.
	theta := 0.99
	alpha := 1.0 / (1.0 - theta)
	nPow := math.Pow(float64(range_), 1.0-theta)
	return low + int64(zipfianSample(rng, uint64(range_), alpha, nPow))
}

// discreteChooser picks among operations based on workload proportions.
type discreteChoice struct {
	weights []float64
	choices []int
}

func newDiscreteChoice(spec YCSBWorkloadSpec) *discreteChoice {
	d := &discreteChoice{}
	if spec.ReadProportion > 0 {
		d.weights = append(d.weights, spec.ReadProportion)
		d.choices = append(d.choices, 0) // READ
	}
	if spec.UpdateProportion > 0 {
		d.weights = append(d.weights, spec.UpdateProportion)
		d.choices = append(d.choices, 1) // UPDATE
	}
	if spec.InsertProportion > 0 {
		d.weights = append(d.weights, spec.InsertProportion)
		d.choices = append(d.choices, 2) // INSERT
	}
	if spec.ScanProportion > 0 {
		d.weights = append(d.weights, spec.ScanProportion)
		d.choices = append(d.choices, 3) // SCAN
	}
	if spec.RMWProportion > 0 {
		d.weights = append(d.weights, spec.RMWProportion)
		d.choices = append(d.choices, 4) // READ-MODIFY-WRITE
	}
	return d
}

func (d *discreteChoice) Next(rng *rand.Rand) int {
	p := rng.Float64()
	cum := 0.0
	for i, w := range d.weights {
		cum += w
		if p < cum {
			return d.choices[i]
		}
	}
	return d.choices[len(d.choices)-1]
}

// ══════════════════════════════════════════════════════════════════════════════
// Standard YCSB Benchmark Runner
// ══════════════════════════════════════════════════════════════════════════════

// YCSBRunner runs standard YCSB workloads against an in-process cache.
type YCSBRunner struct {
	h      *algHarness
	cfg    YCSBConfig
	spec   YCSBWorkloadSpec
	chooser ycsbKeyChooser
	opSel  *discreteChoice

	// Statistics
	readOps    atomic.Int64
	updateOps  atomic.Int64
	insertOps  atomic.Int64
	scanOps    atomic.Int64
	rmwOps     atomic.Int64
	hitCount   atomic.Int64
	missCount  atomic.Int64

	insertSeq atomic.Int64  // monotonically increasing insert key counter
	latest    *latestChooser // non-nil for "latest" distribution
}

// NewYCSBRunner creates a YCSB runner for the given workload.
func NewYCSBRunner(h *algHarness, spec YCSBWorkloadSpec, cfg YCSBConfig) *YCSBRunner {
	if cfg.RecordCount == 0 {
		cfg = DefaultYCSBConfig()
	}
	if cfg.InsertStart == 0 {
		cfg.InsertStart = cfg.RecordCount + 1
	}

	r := &YCSBRunner{
		h:    h,
		cfg:  cfg,
		spec: spec,
	}

	// Build the key chooser based on request distribution.
	switch spec.RequestDist {
	case "uniform":
		r.chooser = newUniformChooser(cfg.RecordCount)
	case "latest":
		r.latest = newLatestChooser(cfg.InsertStart)
		r.chooser = r.latest
	default: // zipfian
		r.chooser = newZipfianChooser(cfg.RecordCount)
	}

	r.opSel = newDiscreteChoice(spec)
	r.insertSeq.Store(cfg.InsertStart)
	return r
}

// Load inserts YCSB records into the cache. This is the YCSB "load" phase.
func (r *YCSBRunner) Load() {
	rng := rand.New(rand.NewSource(42)) // deterministic seed for reproducibility
	for i := int64(0); i < r.cfg.RecordCount; i++ {
		keyNum := i
		if !r.cfg.OrderedKeys {
			keyNum = hashKey(i) % r.cfg.RecordCount
		}
		key := ycsbKey(keyNum)
		record := buildRecord(rng, r.cfg)
		data := serializeRecord(record)
		r.h.cache.Set(key, data, 0)
	}
}

// DoTransaction executes a single YCSB transaction (one operation).
func (r *YCSBRunner) DoTransaction(rng *rand.Rand) {
	op := r.opSel.Next(rng)

	switch op {
	case 0: // READ
		r.doRead(rng)
	case 1: // UPDATE
		r.doUpdate(rng)
	case 2: // INSERT
		r.doInsert(rng)
	case 3: // SCAN
		r.doScan(rng)
	case 4: // READ-MODIFY-WRITE
		r.doRMW(rng)
	}
}

func (r *YCSBRunner) doRead(rng *rand.Rand) {
	keyNum := r.chooser.Next(rng)
	key := ycsbKey(keyNum)
	_, err := r.h.cache.Get(key)
	if err == nil {
		r.hitCount.Add(1)
	} else {
		r.missCount.Add(1)
	}
	r.readOps.Add(1)
	r.h.ops.Add(1)
}

func (r *YCSBRunner) doUpdate(rng *rand.Rand) {
	keyNum := r.chooser.Next(rng)
	key := ycsbKey(keyNum)

	// Read existing record, update one random field, write back.
	existing, err := r.h.cache.Get(key)
	if err != nil {
		// Key doesn't exist: treat as insert
		record := buildRecord(rng, r.cfg)
		r.h.cache.Set(key, serializeRecord(record), 0)
		r.updateOps.Add(1)
		r.h.ops.Add(1)
		return
	}

	fields := deserializeRecord(existing)
	if fields == nil {
		fields = buildRecord(rng, r.cfg)
	}

	// Update one random field
	fieldIdx := rng.Int63n(r.cfg.FieldCount)
	fieldName := fmt.Sprintf("field%d", fieldIdx)
	newVal := make([]byte, r.cfg.FieldLength)
	for j := range newVal {
		newVal[j] = byte(rng.Intn(256))
	}
	fields[fieldName] = newVal

	r.h.cache.Set(key, serializeRecord(fields), 0)
	r.updateOps.Add(1)
	r.h.ops.Add(1)
}

func (r *YCSBRunner) doInsert(rng *rand.Rand) {
	// YCSB insert: a new key from beyond the preloaded key space.
	keyNum := r.insertSeq.Add(1) - 1
	if r.latest != nil {
		r.latest.recordInsert(keyNum)
	}
	key := ycsbKey(keyNum)
	record := buildRecord(rng, r.cfg)
	r.h.cache.Set(key, serializeRecord(record), 0)
	r.insertOps.Add(1)
	r.h.ops.Add(1)
}

func (r *YCSBRunner) doScan(rng *rand.Rand) {
	keyNum := r.chooser.Next(rng)
	scanLen := rng.Intn(r.cfg.ScanLength) + 1

	for i := 0; i < scanLen; i++ {
		key := ycsbKey(keyNum + int64(i))
		_, err := r.h.cache.Get(key)
		if err == nil {
			r.hitCount.Add(1)
		} else {
			r.missCount.Add(1)
		}
	}
	r.scanOps.Add(1)
	r.h.ops.Add(int64(scanLen))
}

func (r *YCSBRunner) doRMW(rng *rand.Rand) {
	// Read-modify-write = read then update
	keyNum := r.chooser.Next(rng)
	key := ycsbKey(keyNum)

	existing, err := r.h.cache.Get(key)
	if err == nil {
		r.hitCount.Add(1)
	} else {
		r.missCount.Add(1)
	}

	fields := deserializeRecord(existing)
	if fields == nil {
		fields = buildRecord(rng, r.cfg)
	}

	// Modify one random field
	fieldIdx := rng.Int63n(r.cfg.FieldCount)
	fieldName := fmt.Sprintf("field%d", fieldIdx)
	newVal := make([]byte, r.cfg.FieldLength)
	for j := range newVal {
		newVal[j] = byte(rng.Intn(256))
	}
	fields[fieldName] = newVal

	r.h.cache.Set(key, serializeRecord(fields), 0)
	r.rmwOps.Add(1)
	r.h.ops.Add(1)
}

// Stats returns the YCSB workload statistics.
func (r *YCSBRunner) Stats() (reads, updates, inserts, scans, rmw, hits, misses int64) {
	return r.readOps.Load(), r.updateOps.Load(), r.insertOps.Load(),
		r.scanOps.Load(), r.rmwOps.Load(), r.hitCount.Load(), r.missCount.Load()
}

// HitRate returns the cache hit rate during the RUN phase.
func (r *YCSBRunner) HitRate() float64 {
	h := r.hitCount.Load()
	m := r.missCount.Load()
	total := h + m
	if total == 0 {
		return 0
	}
	return float64(h) / float64(total)
}

// ResetStats clears operation counters (for measurement windows).
func (r *YCSBRunner) ResetStats() {
	r.readOps.Store(0)
	r.updateOps.Store(0)
	r.insertOps.Store(0)
	r.scanOps.Store(0)
	r.rmwOps.Store(0)
	r.hitCount.Store(0)
	r.missCount.Store(0)
	r.h.ops.Store(0)
}

// YCSBRunnerConfig bundles a YCSB runner with goroutine-local state.
type ycsbWorker struct {
	runner *YCSBRunner
	rng    *rand.Rand
}

func (r *YCSBRunner) startWorkers(n int, stop <-chan struct{}, wg *sync.WaitGroup) {
	for g := 0; g < n; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(gid) + time.Now().UnixNano()))
			for {
				select {
				case <-stop:
					return
				default:
				}
				t0 := time.Now()
				r.DoTransaction(rng)
				r.h.recordLat(time.Since(t0).Nanoseconds())
			}
		}(g)
	}
}

// RunStandardYCSB runs a full YCSB benchmark (LOAD + RUN) against a single algorithm.
// Returns the result row for the comparison table.
func RunStandardYCSB(h *algHarness, spec YCSBWorkloadSpec, cfg YCSBConfig, runSec int) YCSBResult {
	runner := NewYCSBRunner(h, spec, cfg)

	// LOAD phase
	runner.Load()

	// RUN phase
	stop := make(chan struct{})
	var wg sync.WaitGroup
	runner.startWorkers(*goroutines, stop, &wg)

	time.Sleep(3 * time.Second) // warmup
	runner.ResetStats()
	runner.h.clearLat()

	prevOps := runner.h.ops.Load()
	time.Sleep(time.Duration(runSec) * time.Second)

	ops := float64(runner.h.ops.Load()-prevOps) / float64(runSec)
	hitRate := runner.HitRate()
	p50, p99, _, _ := runner.h.latStats()
	rds, upds, inss, scns, rmws, hits, misses := runner.Stats()

	close(stop)
	wg.Wait()

	return YCSBResult{
		Name:       spec.Name,
		OpsPerSec:  ops,
		HitRate:    hitRate,
		P50:        p50,
		P99:        p99,
		Reads:      rds,
		Updates:    upds,
		Inserts:    inss,
		Scans:      scns,
		RMWs:       rmws,
		Hits:       hits,
		Misses:     misses,
	}
}

// ══════════════════════════════════════════════════════════════════════════════
// YCSB Result Type
// ══════════════════════════════════════════════════════════════════════════════

type YCSBResult struct {
	Name      string  `json:"workload"`
	OpsPerSec float64 `json:"ops"`
	HitRate   float64 `json:"hit_rate"`
	P50       float64 `json:"p50_us"`
	P99       float64 `json:"p99_us"`
	Reads     int64   `json:"reads"`
	Updates   int64   `json:"updates"`
	Inserts   int64   `json:"inserts"`
	Scans     int64   `json:"scans"`
	RMWs      int64   `json:"rmws"`
	Hits      int64   `json:"hits"`
	Misses    int64   `json:"misses"`
}

func (r YCSBResult) String() string {
	return fmt.Sprintf("%s: ops=%.0f/s hitRate=%.1f%% p50=%.0fus p99=%.0fus r=%d u=%d i=%d s=%d rmw=%d",
		r.Name, r.OpsPerSec, r.HitRate*100, r.P50, r.P99,
		r.Reads, r.Updates, r.Inserts, r.Scans, r.RMWs)
}

// ══════════════════════════════════════════════════════════════════════════════
// Multi-Workload Comparison
// ══════════════════════════════════════════════════════════════════════════════

// RunYCSBComparison runs all 6 YCSB workloads against a set of algorithms.
// It prints a comparison table to stdout and returns JSON-serializable results.
func RunYCSBComparison(algorithms []AlgorithmFactory, workloads []YCSBWorkloadSpec, cfg YCSBConfig, runSec int) []YCSBComparisonRow {
	type row struct {
		AlgName  string
		WLName   string
		Ops      float64
		HitRate  float64
		P99      float64
		FinalSh  int64
	}

	var results []YCSBComparisonRow
	ctx := context.Background()

	for _, alg := range algorithms {
		for _, wl := range workloads {
			ar, h := alg.Create()

			// Start the algorithm
			decCh := make(chan string, 64)
			algCtx, cancel := context.WithCancel(ctx)
			algDone := make(chan struct{})
			go func() {
				defer close(algDone)
				ar.Run(algCtx, decCh)
			}()

			// Drain decisions
			go func() {
				for range decCh {
				}
			}()

			// Run YCSB
			result := RunStandardYCSB(h, wl, cfg, runSec)

			cancel()
			<-algDone

			h.sample()
			finalSh := h.shards.Load()
			h.stop()

			results = append(results, YCSBComparisonRow{
				Algorithm:  alg.Name,
				Workload:   wl.Name,
				OpsPerSec:  result.OpsPerSec,
				HitRate:    result.HitRate,
				P99:        result.P99,
				FinalShards: finalSh,
			})
		}
	}
	_ = results
	return results
}

// AlgorithmFactory creates an algorithm+harness pair. Matches the existing
// benchmark factory pattern in metrics_m8.go.
type AlgorithmFactory struct {
	Name   string
	Create func() (interface{ Run(context.Context, chan<- string) }, *algHarness)
}

type YCSBComparisonRow struct {
	Algorithm   string  `json:"algorithm"`
	Workload    string  `json:"workload"`
	OpsPerSec   float64 `json:"ops"`
	HitRate     float64 `json:"hit_rate"`
	P99         float64 `json:"p99_us"`
	FinalShards int64   `json:"final_shards"`
}
