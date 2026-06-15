package mcache

import (
	"fmt"
	"os"

	"github.com/atoncooper/mmis/ds/stream"
	"github.com/atoncooper/mmis/ds/vector"
	"path/filepath"
	"sync"
	"time"

	"github.com/atoncooper/mmis/ds/bitmap"
	"github.com/atoncooper/mmis/ds/hash"
	jsond "github.com/atoncooper/mmis/ds/json"
	"github.com/atoncooper/mmis/ds/list"
	zsetd "github.com/atoncooper/mmis/ds/zset"
	hlld "github.com/atoncooper/mmis/ds/hll"
	"github.com/atoncooper/mmis/rehash"
	"github.com/atoncooper/mmis/ds/set"
)

const subShardsPerShard = 8

// subShard is a lock-protected partition within a shard.
// Each subShard has its own RWMutex, entry map, and independent LRU/LFU policy.
type subShard struct {
	mu      sync.RWMutex
	entries map[string]cacheEntry
	policy  EvictionPolicy
}

// shard is a thread-safe partition of the cache.
// String key entries are split across 8 sub-shards for lower lock contention.
// Set/Hash/List operations use shared maps with dedicated locks (low-frequency ops).
type shard struct {
	subs       [subShardsPerShard]*subShard
	numSubs    int // actual number of active sub-shards (≤8)
	maxSubSize int // per-subShard max entry count

	// Set/Hash/List maps use dedicated locks (not sub-sharded — low frequency).
	setMu  sync.RWMutex
	sets   map[string]*set.Set
	hashMu sync.RWMutex
	hashes map[string]*hash.Hash
	listMu sync.RWMutex
	lists  map[string]*list.List
	streamMu sync.RWMutex
	streams  map[string]*stream.Stream
	vectorMu sync.RWMutex
	vectors  map[string]*vector.VectorSet
	jsonMu  sync.RWMutex
	jsons   map[string]*jsonEntry
	zsetMu  sync.RWMutex
	zsets   map[string]*zsetd.ZSet
	hllMu    sync.RWMutex
	hlls    map[string]*hlld.HLL

	observer CacheObserver
}

// jsonEntry wraps a JSON document with optional disk storage for large data.
type jsonEntry struct {
	doc      *jsond.JSON // nil when on disk
	onDisk   bool        // true when persisted to file
	filePath string      // e.g. data/json/00/hash.json.z
	size     int         // uncompressed size
}

var jsonDiskThreshold int64 = 1 << 20 // 1 MB default

func (e *jsonEntry) loadFromDisk() {
	if e.doc != nil || !e.onDisk {
		return
	}
	data, err := os.ReadFile(e.filePath)
	if err != nil {
		return
	}
	e.doc = jsond.Deserialize(data)
	e.onDisk = false
}

func (e *jsonEntry) saveToDisk(key string) {
	if e.doc == nil {
		return
	}
	data := e.doc.Serialize()
	if len(data) == 0 {
		return
	}
	h := jsonKeyHash(key)
	dir := fmt.Sprintf("data/json/%02x", h&0xFF)
	os.MkdirAll(dir, 0755)
	path := fmt.Sprintf("%s/%016x.json.z", dir, h)
	os.WriteFile(path, data, 0644)
	e.filePath = path
	e.onDisk = true
	e.doc = nil
}

func jsonKeyHash(s string) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

// effectiveSubShards returns the number of sub-shards to use for the given maxSize.
// For small maxSize, fewer sub-shards preserve the exact capacity limit.
func effectiveSubShards(maxSize int) int {
	if maxSize <= 0 {
		return subShardsPerShard
	}
	n := maxSize / 2 // each sub-shard should hold at least 2 entries
	if n < 1 {
		n = 1
	}
	if n > subShardsPerShard {
		n = subShardsPerShard
	}
	return n
}

// newShard creates a shard with sub-shards, each having its own policy instance.
// When maxSize is small (<16), fewer sub-shards are used to preserve capacity semantics.
func newShard(policyFactory func() EvictionPolicy, maxSize int, observer CacheObserver) *shard {
	s := &shard{
		sets:     make(map[string]*set.Set),
		hashes:   make(map[string]*hash.Hash),
		lists:    make(map[string]*list.List),
		streams:  make(map[string]*stream.Stream),
		vectors:  make(map[string]*vector.VectorSet),
		jsons:    make(map[string]*jsonEntry),
		zsets:    make(map[string]*zsetd.ZSet),
		hlls:    make(map[string]*hlld.HLL),
		observer: observer,
	}
	nSub := effectiveSubShards(maxSize)
	subMax := maxSize / nSub
	if subMax < 1 && maxSize > 0 {
		subMax = 1
	}
	s.numSubs = nSub
	s.maxSubSize = subMax
	for i := 0; i < nSub; i++ {
		s.subs[i] = &subShard{
			entries: make(map[string]cacheEntry),
			policy:  policyFactory(),
		}
	}
	// Remaining sub-shard slots stay nil; subIndex maps to valid sub-shards only.
	return s
}

// subIndex maps a key to a sub-shard index using FNV-1a hash for uniform distribution.
//
// shardIndex extracts bits 0–(log₂(shardCount)-1) via &mask.  To avoid bit-level
// correlation, subIndex discards the low 10 bits (supporting up to 1024 shards)
// and uses the remaining high bits modulo numSubs.
//
// Constraint: maxShards ≤ 1024.  If raised, increase the shift to
// bits.Len(uint(shardCount)).
func (s *shard) subIndex(key string) int {
	h := uint32(2166136261)
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return int((h >> 10) % uint32(s.numSubs))
}


// --- KV operations (hot path — routed to sub-shard) ---

func (s *shard) get(key string) ([]byte, bool) {
	idx := s.subIndex(key)
	sub := s.subs[idx]
	sub.mu.RLock()
	entry, ok := sub.entries[key]
	sub.mu.RUnlock()

	if !ok {
		return nil, false
	}
	if entry.isExpired() {
		sub.mu.Lock()
		if e, ok2 := sub.entries[key]; ok2 && e.isExpired() {
			delete(sub.entries, key)
			sub.policy.OnRemove(key)
		}
		sub.mu.Unlock()
		return nil, false
	}
	return append([]byte(nil), entry.value...), true
}

func (s *shard) Set(key string, value []byte, ttl time.Duration) []string {
	idx := s.subIndex(key)
	sub := s.subs[idx]
	sub.mu.Lock()
	defer sub.mu.Unlock()
	_, existed := sub.entries[key]
	sub.entries[key] = newEntry(value, ttl)
	var evicted []string
	if existed {
		sub.policy.OnAccess(key)
	} else {
		sub.policy.OnAdd(key)
		for s.maxSubSize > 0 && len(sub.entries) > s.maxSubSize {
			evictKey, ok := sub.policy.Evict()
			if !ok {
				break
			}
			delete(sub.entries, evictKey)
			evicted = append(evicted, evictKey)
		}
	}
	return evicted
}

func (s *shard) Del(key string) {
	idx := s.subIndex(key)
	sub := s.subs[idx]
	sub.mu.Lock()
	if _, ok := sub.entries[key]; ok {
		delete(sub.entries, key)
		sub.policy.OnRemove(key)
	}
	sub.mu.Unlock()

	// Typed maps use dedicated locks; lock ordering: always acquire typed locks after sub lock.
	s.setMu.Lock()
	delete(s.sets, key)
	s.setMu.Unlock()
	s.hashMu.Lock()
	delete(s.hashes, key)
	s.hashMu.Unlock()
	s.listMu.Lock()
	delete(s.lists, key)
	s.listMu.Unlock()
	s.streamMu.Lock()
	delete(s.streams, key)
	s.streamMu.Unlock()
	s.vectorMu.Lock()
	delete(s.vectors, key)
	s.vectorMu.Unlock()
	s.jsonMu.Lock()
	delete(s.jsons, key)
	s.jsonMu.Unlock()
	s.zsetMu.Lock()
	delete(s.zsets, key)
	s.zsetMu.Unlock()
	s.hllMu.Lock()
	delete(s.hlls, key)
	s.hllMu.Unlock()
}

// --- Iteration methods (acquire all sub-shard locks in ascending order) ---

func (s *shard) Len() int {
	count := 0
	for i := 0; i < s.numSubs; i++ {
		sub := s.subs[i]
		sub.mu.RLock()
		for _, e := range sub.entries {
			if !e.isExpired() {
				count++
			}
		}
		sub.mu.RUnlock()
	}
	return count
}

func (s *shard) cleanup() int {
	removed := 0
	for i := 0; i < s.numSubs; i++ {
		sub := s.subs[i]
		sub.mu.Lock()
		for k, e := range sub.entries {
			if e.isExpired() {
				delete(sub.entries, k)
				sub.policy.OnRemove(k)
				removed++
			}
		}
		sub.mu.Unlock()
	}
	return removed
}

// swapPolicy replaces all sub-shard policies. Locks sub-shards in ascending order
// to prevent deadlock with concurrent Set/Get/Del which lock a single sub-shard.
func (s *shard) swapPolicy(newPolicyFunc func() EvictionPolicy) {
	for i := 0; i < s.numSubs; i++ {
		sub := s.subs[i]
		sub.mu.Lock()
		newPolicy := newPolicyFunc()
		for k := range sub.entries {
			newPolicy.OnAdd(k)
		}
		sub.policy = newPolicy
		sub.mu.Unlock()
	}
}

func (s *shard) ExtractN(n int) []rehash.Item {
	items := make([]rehash.Item, 0, n)
	now := time.Now().UnixNano()
	for i := 0; i < subShardsPerShard && len(items) < n; i++ {
		sub := s.subs[i]
		sub.mu.Lock()
		for k, e := range sub.entries {
			if e.expiresAt > 0 && now >= e.expiresAt {
				delete(sub.entries, k)
				sub.policy.OnRemove(k)
				continue
			}
			var ttl time.Duration
			if e.expiresAt > 0 {
				ttl = time.Until(time.Unix(0, e.expiresAt))
				if ttl <= 0 {
					delete(sub.entries, k)
					sub.policy.OnRemove(k)
					continue
				}
			}
			items = append(items, rehash.Item{
				Key:   k,
				Value: append([]byte(nil), e.value...),
				TTL:   ttl,
			})
			delete(sub.entries, k)
			sub.policy.OnRemove(k)
			if len(items) >= n {
				sub.mu.Unlock()
				return items
			}
		}
		sub.mu.Unlock()
	}
	return items
}

// --- Key management (iterate all sub-shards) ---

func (s *shard) keyExists(key string) bool {
	idx := s.subIndex(key)
	sub := s.subs[idx]
	sub.mu.RLock()
	e, ok := sub.entries[key]
	sub.mu.RUnlock()
	if ok && !e.isExpired() {
		return true
	}
	// Check typed maps
	s.setMu.RLock()
	_, ok = s.sets[key]
	s.setMu.RUnlock()
	if ok {
		return true
	}
	s.hashMu.RLock()
	_, ok = s.hashes[key]
	s.hashMu.RUnlock()
	if ok {
		return true
	}
	s.listMu.RLock()
	_, ok = s.lists[key]
	s.listMu.RUnlock()
	if ok {
		return true
	}
	s.streamMu.RLock()
	_, ok = s.streams[key]
	s.streamMu.RUnlock()
	if ok {
		return true
	}
	s.vectorMu.RLock()
	_, ok = s.vectors[key]
	s.vectorMu.RUnlock()
	if ok {
		return true
	}
	s.jsonMu.RLock()
	_, ok = s.jsons[key]
	s.jsonMu.RUnlock()
	return ok
}

func (s *shard) keyType(key string) byte {
	idx := s.subIndex(key)
	sub := s.subs[idx]
	sub.mu.RLock()
	e, ok := sub.entries[key]
	sub.mu.RUnlock()
	if ok && !e.isExpired() {
		return 1 // KeyTypeString
	}

	s.setMu.RLock()
	_, ok = s.sets[key]
	s.setMu.RUnlock()
	if ok {
		return 2
	}
	s.hashMu.RLock()
	_, ok = s.hashes[key]
	s.hashMu.RUnlock()
	if ok {
		return 3
	}
	s.listMu.RLock()
	_, ok = s.lists[key]
	s.listMu.RUnlock()
	if ok {
		return 4
	}
	s.streamMu.RLock()
	_, ok = s.streams[key]
	s.streamMu.RUnlock()
	if ok {
		return 6
	}
	s.vectorMu.RLock()
	_, ok = s.vectors[key]
	s.vectorMu.RUnlock()
	if ok {
		return 7
	}
	s.jsonMu.RLock()
	_, ok = s.jsons[key]
	s.jsonMu.RUnlock()
	if ok {
		return 8
	}
	return 0
}

func (s *shard) expire(key string, ttl time.Duration) bool {
	idx := s.subIndex(key)
	sub := s.subs[idx]
	sub.mu.Lock()
	defer sub.mu.Unlock()
	e, ok := sub.entries[key]
	if !ok || e.isExpired() {
		return false
	}
	e.expiresAt = time.Now().Add(ttl).UnixNano()
	sub.entries[key] = e
	return true
}

func (s *shard) persist(key string) bool {
	idx := s.subIndex(key)
	sub := s.subs[idx]
	sub.mu.Lock()
	defer sub.mu.Unlock()
	e, ok := sub.entries[key]
	if !ok || e.isExpired() {
		return false
	}
	e.expiresAt = 0
	sub.entries[key] = e
	return true
}

func (s *shard) ttlSeconds(key string) int64 {
	idx := s.subIndex(key)
	sub := s.subs[idx]
	sub.mu.RLock()
	defer sub.mu.RUnlock()
	e, ok := sub.entries[key]
	if !ok {
		return -2
	}
	if e.expiresAt <= 0 {
		return -1
	}
	remaining := time.Until(time.Unix(0, e.expiresAt))
	if remaining <= 0 {
		return -2
	}
	return int64(remaining / time.Second)
}

func (s *shard) ttlMillis(key string) int64 {
	idx := s.subIndex(key)
	sub := s.subs[idx]
	sub.mu.RLock()
	defer sub.mu.RUnlock()
	e, ok := sub.entries[key]
	if !ok {
		return -2
	}
	if e.expiresAt <= 0 {
		return -1
	}
	remaining := time.Until(time.Unix(0, e.expiresAt))
	if remaining <= 0 {
		return -2
	}
	return remaining.Milliseconds()
}

func (s *shard) matchKeys(pattern string) []string {
	var matched []string
	for i := 0; i < s.numSubs; i++ {
		sub := s.subs[i]
		sub.mu.RLock()
		for k, e := range sub.entries {
			if !e.isExpired() {
				if ok, _ := filepath.Match(pattern, k); ok {
					matched = append(matched, k)
				}
			}
		}
		sub.mu.RUnlock()
	}
	// Also check typed maps
	s.setMu.RLock()
	for k := range s.sets {
		if ok, _ := filepath.Match(pattern, k); ok {
			matched = append(matched, k)
		}
	}
	s.setMu.RUnlock()
	s.hashMu.RLock()
	for k := range s.hashes {
		if ok, _ := filepath.Match(pattern, k); ok {
			matched = append(matched, k)
		}
	}
	s.hashMu.RUnlock()
	s.listMu.RLock()
	for k := range s.lists {
		if ok, _ := filepath.Match(pattern, k); ok {
			matched = append(matched, k)
		}
	}
	s.listMu.RUnlock()
	return matched
}

// --- Set operations (shared locks, not sub-sharded — low frequency) ---

func (s *shard) sAdd(key string, elems ...string) int {
	s.setMu.Lock()
	defer s.setMu.Unlock()
	ss, ok := s.sets[key]
	if !ok {
		ss = set.New()
		s.sets[key] = ss
	}
	return ss.Add(elems...)
}

func (s *shard) sRem(key string, elems ...string) int {
	s.setMu.Lock()
	defer s.setMu.Unlock()
	ss, ok := s.sets[key]
	if !ok {
		return 0
	}
	n := ss.Rem(elems...)
	if ss.Card() == 0 {
		delete(s.sets, key)
	}
	return n
}

func (s *shard) sIsMember(key, elem string) bool {
	s.setMu.RLock()
	defer s.setMu.RUnlock()
	ss, ok := s.sets[key]
	if !ok {
		return false
	}
	return ss.IsMember(elem)
}

func (s *shard) sMembers(key string) []string {
	s.setMu.RLock()
	defer s.setMu.RUnlock()
	ss, ok := s.sets[key]
	if !ok {
		return nil
	}
	return ss.Members()
}

func (s *shard) sCard(key string) int {
	s.setMu.RLock()
	defer s.setMu.RUnlock()
	ss, ok := s.sets[key]
	if !ok {
		return 0
	}
	return ss.Card()
}

func (s *shard) sPop(key string) (string, bool) {
	s.setMu.Lock()
	defer s.setMu.Unlock()
	ss, ok := s.sets[key]
	if !ok {
		return "", false
	}
	elem, ok := ss.Pop()
	if !ok {
		return "", false
	}
	if ss.Card() == 0 {
		delete(s.sets, key)
	}
	return elem, true
}

func (s *shard) sRandMember(key string, count int) []string {
	s.setMu.RLock()
	defer s.setMu.RUnlock()
	ss, ok := s.sets[key]
	if !ok {
		return nil
	}
	return ss.RandMember(count)
}

func (s *shard) getSet(key string) *set.Set {
	s.setMu.RLock()
	defer s.setMu.RUnlock()
	return s.sets[key]
}

// --- Hash operations (shared locks, not sub-sharded) ---

func (s *shard) hSet(key, field, value string) int {
	s.hashMu.Lock()
	defer s.hashMu.Unlock()
	h, ok := s.hashes[key]
	if !ok {
		h = hash.New()
		s.hashes[key] = h
	}
	return h.HSet(field, value)
}

func (s *shard) hSetNX(key, field, value string) bool {
	s.hashMu.Lock()
	defer s.hashMu.Unlock()
	h, ok := s.hashes[key]
	if !ok {
		h = hash.New()
		s.hashes[key] = h
	}
	return h.HSetNX(field, value)
}

func (s *shard) hGet(key, field string) (string, bool) {
	s.hashMu.RLock()
	defer s.hashMu.RUnlock()
	h, ok := s.hashes[key]
	if !ok {
		return "", false
	}
	return h.HGet(field)
}

func (s *shard) hDel(key string, fields ...string) int {
	s.hashMu.Lock()
	defer s.hashMu.Unlock()
	h, ok := s.hashes[key]
	if !ok {
		return 0
	}
	n := h.HDel(fields...)
	if h.HLen() == 0 {
		delete(s.hashes, key)
	}
	return n
}

func (s *shard) hExists(key, field string) bool {
	s.hashMu.RLock()
	defer s.hashMu.RUnlock()
	h, ok := s.hashes[key]
	if !ok {
		return false
	}
	return h.HExists(field)
}

func (s *shard) hGetAll(key string) map[string]string {
	s.hashMu.RLock()
	defer s.hashMu.RUnlock()
	h, ok := s.hashes[key]
	if !ok {
		return nil
	}
	return h.HGetAll()
}

func (s *shard) hKeys(key string) []string {
	s.hashMu.RLock()
	defer s.hashMu.RUnlock()
	h, ok := s.hashes[key]
	if !ok {
		return nil
	}
	return h.HKeys()
}

func (s *shard) hVals(key string) []string {
	s.hashMu.RLock()
	defer s.hashMu.RUnlock()
	h, ok := s.hashes[key]
	if !ok {
		return nil
	}
	return h.HVals()
}

func (s *shard) hLen(key string) int {
	s.hashMu.RLock()
	defer s.hashMu.RUnlock()
	h, ok := s.hashes[key]
	if !ok {
		return 0
	}
	return h.HLen()
}

func (s *shard) hStrLen(key, field string) int {
	s.hashMu.RLock()
	defer s.hashMu.RUnlock()
	h, ok := s.hashes[key]
	if !ok {
		return 0
	}
	return h.HStrLen(field)
}

func (s *shard) hIncrBy(key, field string, delta int64) (int64, error) {
	s.hashMu.Lock()
	defer s.hashMu.Unlock()
	h, ok := s.hashes[key]
	if !ok {
		h = hash.New()
		s.hashes[key] = h
	}
	return h.HIncrBy(field, delta)
}

func (s *shard) hIncrByFloat(key, field string, delta float64) (float64, error) {
	s.hashMu.Lock()
	defer s.hashMu.Unlock()
	h, ok := s.hashes[key]
	if !ok {
		h = hash.New()
		s.hashes[key] = h
	}
	return h.HIncrByFloat(field, delta)
}

func (s *shard) hmGet(key string, fields ...string) []any {
	s.hashMu.RLock()
	defer s.hashMu.RUnlock()
	h, ok := s.hashes[key]
	if !ok {
		out := make([]any, len(fields))
		return out
	}
	return h.HMGet(fields...)
}

func (s *shard) hmSet(key string, fvPairs ...string) {
	s.hashMu.Lock()
	defer s.hashMu.Unlock()
	h, ok := s.hashes[key]
	if !ok {
		h = hash.New()
		s.hashes[key] = h
	}
	h.HMSet(fvPairs...)
}

// --- List operations (shared locks, not sub-sharded) ---

func (s *shard) lPush(key string, elems ...string) int {
	s.listMu.Lock()
	defer s.listMu.Unlock()
	l, ok := s.lists[key]
	if !ok {
		l = list.New()
		s.lists[key] = l
	}
	return l.LPush(elems...)
}

func (s *shard) rPush(key string, elems ...string) int {
	s.listMu.Lock()
	defer s.listMu.Unlock()
	l, ok := s.lists[key]
	if !ok {
		l = list.New()
		s.lists[key] = l
	}
	return l.RPush(elems...)
}

func (s *shard) lPop(key string) (string, bool) {
	s.listMu.Lock()
	defer s.listMu.Unlock()
	l, ok := s.lists[key]
	if !ok {
		return "", false
	}
	elem, ok := l.LPop()
	if !ok {
		return "", false
	}
	if l.LLen() == 0 {
		delete(s.lists, key)
	}
	return elem, true
}

func (s *shard) rPop(key string) (string, bool) {
	s.listMu.Lock()
	defer s.listMu.Unlock()
	l, ok := s.lists[key]
	if !ok {
		return "", false
	}
	elem, ok := l.RPop()
	if !ok {
		return "", false
	}
	if l.LLen() == 0 {
		delete(s.lists, key)
	}
	return elem, true
}

func (s *shard) lLen(key string) int {
	s.listMu.RLock()
	defer s.listMu.RUnlock()
	l, ok := s.lists[key]
	if !ok {
		return 0
	}
	return l.LLen()
}

func (s *shard) lRange(key string, start, stop int) []string {
	s.listMu.RLock()
	defer s.listMu.RUnlock()
	l, ok := s.lists[key]
	if !ok {
		return nil
	}
	return l.LRange(start, stop)
}

func (s *shard) lIndex(key string, index int) (string, bool) {
	s.listMu.RLock()
	defer s.listMu.RUnlock()
	l, ok := s.lists[key]
	if !ok {
		return "", false
	}
	return l.LIndex(index)
}

func (s *shard) lSet(key string, index int, value string) bool {
	s.listMu.Lock()
	defer s.listMu.Unlock()
	l, ok := s.lists[key]
	if !ok {
		return false
	}
	return l.LSet(index, value)
}

func (s *shard) lRem(key string, count int, value string) int {
	s.listMu.Lock()
	defer s.listMu.Unlock()
	l, ok := s.lists[key]
	if !ok {
		return 0
	}
	n := l.LRem(count, value)
	if l.LLen() == 0 {
		delete(s.lists, key)
	}
	return n
}

func (s *shard) lTrim(key string, start, stop int) {
	s.listMu.Lock()
	defer s.listMu.Unlock()
	l, ok := s.lists[key]
	if !ok {
		return
	}
	l.LTrim(start, stop)
	if l.LLen() == 0 {
		delete(s.lists, key)
	}
}

func (s *shard) lInsert(key string, before bool, pivot, value string) int {
	s.listMu.Lock()
	defer s.listMu.Unlock()
	l, ok := s.lists[key]
	if !ok {
		return 0
	}
	return l.LInsert(before, pivot, value)
}

func (s *shard) lPos(key string, value string, rank, count, maxLen int) []int {
	s.listMu.RLock()
	defer s.listMu.RUnlock()
	l, ok := s.lists[key]
	if !ok {
		return nil
	}
	return l.LPos(value, rank, count, maxLen)
}

// --- Bitmap operations (operate on KV entries via subShard) ---

func (s *shard) setBit(key string, offset int64, bit byte) (int, error) {
	idx := s.subIndex(key)
	sub := s.subs[idx]
	sub.mu.Lock()
	defer sub.mu.Unlock()

	e, ok := sub.entries[key]
	var data []byte
	if ok && !e.isExpired() {
		data = e.value
	}
	data, old := bitmap.SetBit(data, offset, bit)
	e = newEntry(data, 0)
	if ok && e.expiresAt > 0 {
		sub.policy.OnAccess(key)
	} else {
		sub.policy.OnAdd(key)
	}
	sub.entries[key] = e
	return old, nil
}

func (s *shard) getBit(key string, offset int64) (int, error) {
	idx := s.subIndex(key)
	sub := s.subs[idx]
	sub.mu.RLock()
	e, ok := sub.entries[key]
	sub.mu.RUnlock()
	if !ok || e.isExpired() {
		return 0, nil
	}
	return bitmap.GetBit(e.value, offset)
}

func (s *shard) bitCount(key string, start, end int64) (int64, error) {
	idx := s.subIndex(key)
	sub := s.subs[idx]
	sub.mu.RLock()
	e, ok := sub.entries[key]
	sub.mu.RUnlock()
	if !ok || e.isExpired() {
		return 0, nil
	}
	return bitmap.BitCount(e.value, start, end), nil
}

func (s *shard) bitPos(key string, bit byte, start, end int64) (int64, error) {
	idx := s.subIndex(key)
	sub := s.subs[idx]
	sub.mu.RLock()
	e, ok := sub.entries[key]
	sub.mu.RUnlock()
	if !ok || e.isExpired() {
		if bit == 0 {
			return 0, nil
		}
		return -1, nil
	}
	return bitmap.BitPos(e.value, bit, start, end), nil
}

func (s *shard) bitOp(op byte, destKey string, srcKeys ...string) (int, error) {
	opStr := opToString(op)
	idx := s.subIndex(destKey)
	sub := s.subs[idx]

	srcVals := make([][]byte, len(srcKeys))
	for i, sk := range srcKeys {
		sidx := s.subIndex(sk)
		ssub := s.subs[sidx]
		ssub.mu.RLock()
		e, ok := ssub.entries[sk]
		if ok && !e.isExpired() {
			srcVals[i] = append([]byte(nil), e.value...)
		}
		ssub.mu.RUnlock()
	}

	result, err := bitmap.BitOp(opStr, srcVals...)
	if err != nil {
		return 0, err
	}

	sub.mu.Lock()
	defer sub.mu.Unlock()
	_, existed := sub.entries[destKey]
	sub.entries[destKey] = newEntry(result, 0)
	if existed {
		sub.policy.OnAccess(destKey)
	} else {
		sub.policy.OnAdd(destKey)
	}
	return len(result), nil
}

func (s *shard) bitField(key string, ops []bitmap.BitFieldOp) ([]int64, error) {
	idx := s.subIndex(key)
	sub := s.subs[idx]
	sub.mu.Lock()
	defer sub.mu.Unlock()

	e, ok := sub.entries[key]
	var data []byte
	if ok && !e.isExpired() {
		data = e.value
	}

	newData, results, err := bitmap.BitField(data, ops)
	if err != nil {
		return nil, err
	}

	e = newEntry(newData, 0)
	if ok {
		sub.policy.OnAccess(key)
	} else {
		sub.policy.OnAdd(key)
	}
	sub.entries[key] = e
	return results, nil
}

func opToString(op byte) string {
	switch op {
	case 0:
		return "AND"
	case 1:
		return "OR"
	case 2:
		return "XOR"
	case 3:
		return "NOT"
	default:
		return "AND"
	}
}

// --- Stream operations (shared locks, not sub-sharded) ---

func (s *shard) xAdd(key string, id stream.StreamID, maxlen int64, fields map[string]string) (stream.StreamID, error) {
	s.streamMu.Lock()
	defer s.streamMu.Unlock()
	st, ok := s.streams[key]
	if !ok {
		st = stream.New()
		s.streams[key] = st
	}
	return st.XAdd(id, false, maxlen, fields)
}

func (s *shard) xRead(key string, id stream.StreamID, count int64) []stream.StreamEntry {
	s.streamMu.RLock()
	defer s.streamMu.RUnlock()
	st, ok := s.streams[key]
	if !ok {
		return nil
	}
	return st.XRead(id, count)
}

func (s *shard) xRange(key string, start, end stream.StreamID, count int64) []stream.StreamEntry {
	s.streamMu.RLock()
	defer s.streamMu.RUnlock()
	st, ok := s.streams[key]
	if !ok {
		return nil
	}
	return st.XRange(start, end, count)
}

func (s *shard) xRevRange(key string, start, end stream.StreamID, count int64) []stream.StreamEntry {
	s.streamMu.RLock()
	defer s.streamMu.RUnlock()
	st, ok := s.streams[key]
	if !ok {
		return nil
	}
	return st.XRevRange(start, end, count)
}

func (s *shard) xLen(key string) int {
	s.streamMu.RLock()
	defer s.streamMu.RUnlock()
	st, ok := s.streams[key]
	if !ok {
		return 0
	}
	return st.XLen()
}

func (s *shard) xDel(key string, ids ...stream.StreamID) int {
	s.streamMu.Lock()
	defer s.streamMu.Unlock()
	st, ok := s.streams[key]
	if !ok {
		return 0
	}
	return st.XDel(ids...)
}

func (s *shard) xTrim(key string, maxlen int64) int {
	s.streamMu.Lock()
	defer s.streamMu.Unlock()
	st, ok := s.streams[key]
	if !ok {
		return 0
	}
	return st.XTrim(maxlen)
}

func (s *shard) xReadGroup(key, group, consumer string, count int64, noack bool) ([]stream.StreamEntry, error) {
	s.streamMu.Lock()
	defer s.streamMu.Unlock()
	st, ok := s.streams[key]
	if !ok {
		return nil, ErrKeyNotFound
	}
	return st.XReadGroup(group, consumer, count, noack)
}

func (s *shard) xGroupCreate(key, group string, id stream.StreamID) error {
	s.streamMu.Lock()
	defer s.streamMu.Unlock()
	st, ok := s.streams[key]
	if !ok {
		st = stream.New()
		s.streams[key] = st
	}
	return st.XGroupCreate(group, id)
}

func (s *shard) xGroupDestroy(key, group string) bool {
	s.streamMu.Lock()
	defer s.streamMu.Unlock()
	st, ok := s.streams[key]
	if !ok {
		return false
	}
	return st.XGroupDestroy(group)
}

func (s *shard) xGroupSetID(key, group string, id stream.StreamID) error {
	s.streamMu.RLock()
	defer s.streamMu.RUnlock()
	st, ok := s.streams[key]
	if !ok {
		return ErrKeyNotFound
	}
	return st.XGroupSetID(group, id)
}

func (s *shard) xAck(key, group string, ids ...stream.StreamID) int {
	s.streamMu.Lock()
	defer s.streamMu.Unlock()
	st, ok := s.streams[key]
	if !ok {
		return 0
	}
	return st.XAck(group, ids...)
}

func (s *shard) xClaim(key, group, consumer string, minIdle time.Duration, ids ...stream.StreamID) ([]stream.StreamEntry, error) {
	s.streamMu.Lock()
	defer s.streamMu.Unlock()
	st, ok := s.streams[key]
	if !ok {
		return nil, ErrKeyNotFound
	}
	return st.XClaim(group, consumer, minIdle, ids...)
}

func (s *shard) xPending(key, group string, start, end stream.StreamID, count int64, consumer string) []stream.PendingEntry {
	s.streamMu.RLock()
	defer s.streamMu.RUnlock()
	st, ok := s.streams[key]
	if !ok {
		return nil
	}
	return st.XPending(group, start, end, count, consumer)
}

func (s *shard) xInfoStream(key string) stream.StreamInfo {
	s.streamMu.RLock()
	defer s.streamMu.RUnlock()
	st, ok := s.streams[key]
	if !ok {
		return stream.StreamInfo{}
	}
	return st.XInfoStream()
}

func (s *shard) xInfoGroups(key string) []stream.GroupInfo {
	s.streamMu.RLock()
	defer s.streamMu.RUnlock()
	st, ok := s.streams[key]
	if !ok {
		return nil
	}
	return st.XInfoGroups()
}

func (s *shard) xInfoConsumers(key, group string) []stream.ConsumerInfo {
	s.streamMu.RLock()
	defer s.streamMu.RUnlock()
	st, ok := s.streams[key]
	if !ok {
		return nil
	}
	return st.XInfoConsumers(group)
}

func (s *shard) xGroupCreateConsumer(key, group, consumer string) bool {
	s.streamMu.Lock()
	defer s.streamMu.Unlock()
	st, ok := s.streams[key]
	if !ok {
		return false
	}
	return st.XGroupCreateConsumer(group, consumer)
}

func (s *shard) xGroupDelConsumer(key, group, consumer string) (int, error) {
	s.streamMu.Lock()
	defer s.streamMu.Unlock()
	st, ok := s.streams[key]
	if !ok {
		return 0, nil
	}
	return st.XGroupDelConsumer(group, consumer)
}

// --- Snapshot helpers for persistence ---

// kvEntry is a read-only snapshot of a single KV entry.
type kvEntry struct {
	Key       string
	Value     []byte
	ExpiresAt int64
}

// hashSnapshot is a read-only snapshot of a hash.
type hashSnapshot struct {
	Key    string
	Fields map[string]string
}

// setSnapshot is a read-only snapshot of a set.
type setSnapshot struct {
	Key     string
	Members []string
}

// listSnapshot is a read-only snapshot of a list.
type listSnapshot struct {
	Key      string
	Elements []string
}

// streamSnapshot is a read-only snapshot of a stream entry.
type streamSnapshot struct {
	Key    string
	Stream *stream.Stream
}

func (s *shard) snapshotKV() []kvEntry {
	var out []kvEntry
	for i := 0; i < s.numSubs; i++ {
		sub := s.subs[i]
		sub.mu.RLock()
		for k, e := range sub.entries {
			if e.isExpired() {
				continue
			}
			out = append(out, kvEntry{
				Key: k, Value: append([]byte(nil), e.value...),
				ExpiresAt: e.expiresAt,
			})
		}
		sub.mu.RUnlock()
	}
	return out
}

func (s *shard) snapshotHashes() []hashSnapshot {
	s.hashMu.RLock()
	defer s.hashMu.RUnlock()
	out := make([]hashSnapshot, 0, len(s.hashes))
	for k, h := range s.hashes {
		out = append(out, hashSnapshot{Key: k, Fields: h.HGetAll()})
	}
	return out
}

func (s *shard) snapshotSets() []setSnapshot {
	s.setMu.RLock()
	defer s.setMu.RUnlock()
	out := make([]setSnapshot, 0, len(s.sets))
	for k, st := range s.sets {
		out = append(out, setSnapshot{Key: k, Members: st.Members()})
	}
	return out
}

func (s *shard) snapshotLists() []listSnapshot {
	s.listMu.RLock()
	defer s.listMu.RUnlock()
	out := make([]listSnapshot, 0, len(s.lists))
	for k, l := range s.lists {
		out = append(out, listSnapshot{Key: k, Elements: l.LRange(0, -1)})
	}
	return out
}

func (s *shard) snapshotStreams() []streamSnapshot {
	s.streamMu.RLock()
	defer s.streamMu.RUnlock()
	out := make([]streamSnapshot, 0, len(s.streams))
	for k, st := range s.streams {
		out = append(out, streamSnapshot{Key: k, Stream: st})
	}
	return out
}

// --- Vector operations ---

func (s *shard) vAdd(key, id string, vec []float32, opts vector.VAddOptions) error {
	s.vectorMu.Lock()
	defer s.vectorMu.Unlock()
	vs, ok := s.vectors[key]
	if !ok {
		cfg := vector.DefaultVectorSetConfig()
		vs = vector.New(len(vec), cfg)
		s.vectors[key] = vs
	}
	return vs.Add(id, vec, opts)
}

func (s *shard) vRem(key string, ids ...string) int {
	s.vectorMu.RLock()
	vs, ok := s.vectors[key]
	s.vectorMu.RUnlock()
	if !ok {
		return 0
	}
	return vs.Remove(ids...)
}

func (s *shard) vCard(key string) int {
	s.vectorMu.RLock()
	vs, ok := s.vectors[key]
	s.vectorMu.RUnlock()
	if !ok {
		return 0
	}
	return vs.Card()
}

func (s *shard) vDim(key string) int {
	s.vectorMu.RLock()
	vs, ok := s.vectors[key]
	s.vectorMu.RUnlock()
	if !ok {
		return 0
	}
	return vs.Dim()
}

func (s *shard) vEmb(key, id string) ([]float32, error) {
	s.vectorMu.RLock()
	vs, ok := s.vectors[key]
	s.vectorMu.RUnlock()
	if !ok {
		return nil, nil
	}
	return vs.Emb(id)
}

func (s *shard) vGetAttr(key, id string) ([]byte, error) {
	s.vectorMu.RLock()
	vs, ok := s.vectors[key]
	s.vectorMu.RUnlock()
	if !ok {
		return nil, nil
	}
	return vs.GetAttr(id)
}

func (s *shard) vSetAttr(key, id string, attrs []byte) error {
	s.vectorMu.RLock()
	vs, ok := s.vectors[key]
	s.vectorMu.RUnlock()
	if !ok {
		return nil
	}
	return vs.SetAttr(id, attrs)
}

func (s *shard) vSim(key string, query []float32, opts vector.VSimOptions) ([]vector.SearchResult, error) {
	s.vectorMu.RLock()
	vs, ok := s.vectors[key]
	s.vectorMu.RUnlock()
	if !ok {
		return nil, nil
	}
	return vs.Sim(query, opts)
}

func (s *shard) vLinks(key, id string) []string {
	s.vectorMu.RLock()
	vs, ok := s.vectors[key]
	s.vectorMu.RUnlock()
	if !ok {
		return nil
	}
	return vs.Links(id)
}

func (s *shard) vRandMember(key string, count int) []string {
	s.vectorMu.RLock()
	vs, ok := s.vectors[key]
	s.vectorMu.RUnlock()
	if !ok {
		return nil
	}
	return vs.RandMember(count)
}

func (s *shard) vInfo(key string) vector.VInfoResult {
	s.vectorMu.RLock()
	vs, ok := s.vectors[key]
	s.vectorMu.RUnlock()
	if !ok {
		return vector.VInfoResult{}
	}
	return vs.Info()
}

func (s *shard) vRange(key string, start, stop int) []string {
	s.vectorMu.RLock()
	vs, ok := s.vectors[key]
	s.vectorMu.RUnlock()
	if !ok {
		return nil
	}
	return vs.Range(start, stop)
}

// vectorSnapshot is a read-only snapshot of a vector set.
type vectorSnapshot struct {
	Key    string
	Vector *vector.VectorSet
}

func (s *shard) snapshotVectors() []vectorSnapshot {
	s.vectorMu.RLock()
	defer s.vectorMu.RUnlock()
	out := make([]vectorSnapshot, 0, len(s.vectors))
	for k, v := range s.vectors {
		out = append(out, vectorSnapshot{Key: k, Vector: v})
	}
	return out
}

// ── JSON methods ──────────────────────────────────────────────────────────────

func (s *shard) jSet(key, path string, value []byte) error {
	s.jsonMu.Lock()
	defer s.jsonMu.Unlock()
	ent, ok := s.jsons[key]
	if !ok {
		ent = &jsonEntry{doc: jsond.New()}
		s.jsons[key] = ent
	}
	return ent.doc.Set(path, value)
}

func (s *shard) jGet(key, path string) ([]byte, error) {
	s.jsonMu.RLock()
	ent, ok := s.jsons[key]
	s.jsonMu.RUnlock()
	if !ok {
		return nil, ErrKeyNotFound
	}
	return ent.doc.Get(path)
}

func (s *shard) jDel(key, path string) (int, error) {
	s.jsonMu.Lock()
	defer s.jsonMu.Unlock()
	ent, ok := s.jsons[key]
	if !ok {
		return 0, ErrKeyNotFound
	}
	n, err := ent.doc.Del(path)
	if n == 0 {
		return n, err
	}
	// If root is now nil, remove the key.
	_ = n
	return 1, nil
}

func (s *shard) jType(key, path string) (string, error) {
	s.jsonMu.RLock()
	ent, ok := s.jsons[key]
	s.jsonMu.RUnlock()
	if !ok {
		return "", ErrKeyNotFound
	}
	return ent.doc.Type(path)
}

// ── ZSet methods ─────────────────────────────────────────────────────────────

func (s *shard) zAdd(key string, scores []float64, members []string) (int, error) {
	s.zsetMu.Lock()
	defer s.zsetMu.Unlock()
	z, ok := s.zsets[key]
	if !ok {
		z = zsetd.New()
		s.zsets[key] = z
	}
	n := 0
	for i := range members {
		n += z.Add(scores[i], members[i])
	}
	return n, nil
}

func (s *shard) zRem(key string, members ...string) (int, error) {
	s.zsetMu.RLock()
	z, ok := s.zsets[key]
	s.zsetMu.RUnlock()
	if !ok {
		return 0, nil
	}
	return z.Rem(members...), nil
}

func (s *shard) zCard(key string) (int, error) {
	s.zsetMu.RLock()
	z, ok := s.zsets[key]
	s.zsetMu.RUnlock()
	if !ok {
		return 0, ErrKeyNotFound
	}
	return z.Card(), nil
}

func (s *shard) zScore(key, member string) (float64, bool, error) {
	s.zsetMu.RLock()
	z, ok := s.zsets[key]
	s.zsetMu.RUnlock()
	if !ok {
		return 0, false, ErrKeyNotFound
	}
	score, ok := z.Score(member)
	return score, ok, nil
}

func (s *shard) zRank(key, member string) (int, bool, error) {
	s.zsetMu.RLock()
	z, ok := s.zsets[key]
	s.zsetMu.RUnlock()
	if !ok {
		return 0, false, ErrKeyNotFound
	}
	r, ok := z.Rank(member)
	return r, ok, nil
}

func (s *shard) zRevRank(key, member string) (int, bool, error) {
	s.zsetMu.RLock()
	z, ok := s.zsets[key]
	s.zsetMu.RUnlock()
	if !ok {
		return 0, false, ErrKeyNotFound
	}
	r, ok := z.RevRank(member)
	return r, ok, nil
}

func (s *shard) zRange(key string, start, stop int, withScores bool) ([]zsetd.ZSetEntry, error) {
	s.zsetMu.RLock()
	z, ok := s.zsets[key]
	s.zsetMu.RUnlock()
	if !ok {
		return nil, ErrKeyNotFound
	}
	return z.Range(start, stop, withScores), nil
}

func (s *shard) zRevRange(key string, start, stop int, withScores bool) ([]zsetd.ZSetEntry, error) {
	s.zsetMu.RLock()
	z, ok := s.zsets[key]
	s.zsetMu.RUnlock()
	if !ok {
		return nil, ErrKeyNotFound
	}
	return z.RevRange(start, stop, withScores), nil
}

func (s *shard) zRangeByScore(key string, min, max float64, minEx, maxEx bool, withScores bool, offset, limit int) ([]zsetd.ZSetEntry, error) {
	s.zsetMu.RLock()
	z, ok := s.zsets[key]
	s.zsetMu.RUnlock()
	if !ok {
		return nil, ErrKeyNotFound
	}
	return z.RangeByScore(min, max, minEx, maxEx, withScores, offset, limit), nil
}

func (s *shard) zCount(key string, min, max float64, minEx, maxEx bool) (int, error) {
	s.zsetMu.RLock()
	z, ok := s.zsets[key]
	s.zsetMu.RUnlock()
	if !ok {
		return 0, ErrKeyNotFound
	}
	return z.Count(min, max, minEx, maxEx), nil
}

func (s *shard) zIncrBy(key string, increment float64, member string) (float64, error) {
	s.zsetMu.Lock()
	defer s.zsetMu.Unlock()
	z, ok := s.zsets[key]
	if !ok {
		z = zsetd.New()
		s.zsets[key] = z
	}
	return z.IncrBy(increment, member)
}

func (s *shard) zRemRangeByRank(key string, start, stop int) (int, error) {
	s.zsetMu.RLock()
	z, ok := s.zsets[key]
	s.zsetMu.RUnlock()
	if !ok {
		return 0, ErrKeyNotFound
	}
	return z.RemRangeByRank(start, stop), nil
}

func (s *shard) zRemRangeByScore(key string, min, max float64, minEx, maxEx bool) (int, error) {
	s.zsetMu.RLock()
	z, ok := s.zsets[key]
	s.zsetMu.RUnlock()
	if !ok {
		return 0, ErrKeyNotFound
	}
	return z.RemRangeByScore(min, max, minEx, maxEx), nil
}

func (s *shard) setNX(key string, value []byte, ttl time.Duration) (bool, error) {
	idx := s.subIndex(key)
	sub := s.subs[idx]
	sub.mu.Lock()
	defer sub.mu.Unlock()
	if _, ok := sub.entries[key]; ok {
		return false, nil
	}
	sub.entries[key] = newEntry(value, ttl)
	sub.policy.OnAdd(key)
	for s.maxSubSize > 0 && len(sub.entries) > s.maxSubSize {
		evictKey, ok := sub.policy.Evict()
		if !ok {
			break
		}
		delete(sub.entries, evictKey)
	}
	return true, nil
}

func (s *shard) delIfEqual(key string, value []byte) (bool, error) {
	idx := s.subIndex(key)
	sub := s.subs[idx]
	sub.mu.Lock()
	defer sub.mu.Unlock()
	entry, ok := sub.entries[key]
	if !ok {
		return false, nil
	}
	if string(entry.value) != string(value) {
		return false, nil
	}
	delete(sub.entries, key)
	sub.policy.OnRemove(key)
	return true, nil
}

func (s *shard) setXX(key string, value []byte, ttl time.Duration) (bool, error) {
	idx := s.subIndex(key)
	sub := s.subs[idx]
	sub.mu.Lock()
	defer sub.mu.Unlock()
	if _, ok := sub.entries[key]; !ok {
		return false, nil
	}
	sub.entries[key] = newEntry(value, ttl)
	sub.policy.OnAccess(key)
	return true, nil
}

func (s *shard) pfAdd(key string, elems [][]byte) (int, error) {
	s.hllMu.Lock()
	defer s.hllMu.Unlock()
	h, ok := s.hlls[key]
	if !ok {
		h = hlld.New()
		s.hlls[key] = h
	}
	changed := 0
	for _, e := range elems {
		if h.Add(e) {
			changed++
		}
	}
	return changed, nil
}

func (s *shard) pfCount(key string) (int64, error) {
	s.hllMu.RLock()
	h, ok := s.hlls[key]
	s.hllMu.RUnlock()
	if !ok {
		return 0, nil
	}
	return h.Count(), nil
}

func (s *shard) pfMerge(key string, sourceKeys []string) error {
	s.hllMu.Lock()
	defer s.hllMu.Unlock()
	dest, ok := s.hlls[key]
	if !ok {
		dest = hlld.New()
		s.hlls[key] = dest
	}
	for _, sk := range sourceKeys {
		src, ok := s.hlls[sk]
		if !ok {
			continue
		}
		dest.Merge(src)
	}
	return nil
}

func (s *shard) jGrep(key, pattern string) ([]jsond.GrepMatch, error) {
	s.jsonMu.RLock()
	ent, ok := s.jsons[key]
	s.jsonMu.RUnlock()
	if !ok {
		return nil, ErrKeyNotFound
	}
	return ent.doc.Grep(pattern)
}
