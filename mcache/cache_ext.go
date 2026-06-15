package mcache

import (
	"time"

	"github.com/atoncooper/mmis/ds/bitmap"
	jsond "github.com/atoncooper/mmis/ds/json"
	"github.com/atoncooper/mmis/ds/stream"
	"github.com/atoncooper/mmis/ds/vector"
	zsetd "github.com/atoncooper/mmis/ds/zset"
)

// --- Hash operations ---

// HSet sets field to value in the hash at key. Returns 1 if field is new, 0 if updated.
func (c *Cache) HSet(key, field, value string) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).hSet(key, field, value), nil
}

// HSetNX sets field to value only if field does not exist.
func (c *Cache) HSetNX(key, field, value string) (bool, error) {
	if err := c.validateOpen(); err != nil {
		return false, err
	}
	if key == "" {
		return false, ErrKeyEmpty
	}
	return c.getShard(key).hSetNX(key, field, value), nil
}

// HGet returns the value of field in the hash at key.
func (c *Cache) HGet(key, field string) (string, error) {
	if err := c.validateOpen(); err != nil {
		return "", err
	}
	if key == "" {
		return "", ErrKeyEmpty
	}
	v, ok := c.getShard(key).hGet(key, field)
	if !ok {
		return "", ErrKeyNotFound
	}
	return v, nil
}

// HDel removes fields from the hash at key. Returns the number of fields removed.
func (c *Cache) HDel(key string, fields ...string) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).hDel(key, fields...), nil
}

// HExists reports whether field exists in the hash at key.
func (c *Cache) HExists(key, field string) (bool, error) {
	if err := c.validateOpen(); err != nil {
		return false, err
	}
	if key == "" {
		return false, ErrKeyEmpty
	}
	return c.getShard(key).hExists(key, field), nil
}

// HGetAll returns all field-value pairs in the hash at key.
func (c *Cache) HGetAll(key string) (map[string]string, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	result := c.getShard(key).hGetAll(key)
	if result == nil {
		return nil, ErrKeyNotFound
	}
	return result, nil
}

// HKeys returns all field names in the hash at key.
func (c *Cache) HKeys(key string) ([]string, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	result := c.getShard(key).hKeys(key)
	if result == nil {
		return nil, ErrKeyNotFound
	}
	return result, nil
}

// HVals returns all values in the hash at key.
func (c *Cache) HVals(key string) ([]string, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	result := c.getShard(key).hVals(key)
	if result == nil {
		return nil, ErrKeyNotFound
	}
	return result, nil
}

// HLen returns the number of fields in the hash at key.
func (c *Cache) HLen(key string) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).hLen(key), nil
}

// HStrLen returns the string length of the value at field in the hash at key.
func (c *Cache) HStrLen(key, field string) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).hStrLen(key, field), nil
}

// HIncrBy increments the integer value of field by delta.
func (c *Cache) HIncrBy(key, field string, delta int64) (int64, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).hIncrBy(key, field, delta)
}

// HIncrByFloat increments the float value of field by delta.
func (c *Cache) HIncrByFloat(key, field string, delta float64) (float64, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).hIncrByFloat(key, field, delta)
}

// HMGet returns values for the given fields. Missing fields return nil.
func (c *Cache) HMGet(key string, fields ...string) ([]any, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).hmGet(key, fields...), nil
}

// HMSet sets multiple field-value pairs in the hash at key.
func (c *Cache) HMSet(key string, fvPairs ...string) error {
	if err := c.validateOpen(); err != nil {
		return err
	}
	if key == "" {
		return ErrKeyEmpty
	}
	c.getShard(key).hmSet(key, fvPairs...)
	return nil
}

// --- List operations ---

// LPush inserts elements at the head of the list at key. Returns new length.
func (c *Cache) LPush(key string, elems ...string) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).lPush(key, elems...), nil
}

// RPush inserts elements at the tail of the list at key. Returns new length.
func (c *Cache) RPush(key string, elems ...string) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).rPush(key, elems...), nil
}

// LPop removes and returns the head element of the list at key.
func (c *Cache) LPop(key string) (string, error) {
	if err := c.validateOpen(); err != nil {
		return "", err
	}
	if key == "" {
		return "", ErrKeyEmpty
	}
	elem, ok := c.getShard(key).lPop(key)
	if !ok {
		return "", ErrKeyNotFound
	}
	return elem, nil
}

// RPop removes and returns the tail element of the list at key.
func (c *Cache) RPop(key string) (string, error) {
	if err := c.validateOpen(); err != nil {
		return "", err
	}
	if key == "" {
		return "", ErrKeyEmpty
	}
	elem, ok := c.getShard(key).rPop(key)
	if !ok {
		return "", ErrKeyNotFound
	}
	return elem, nil
}

// LLen returns the number of elements in the list at key.
func (c *Cache) LLen(key string) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).lLen(key), nil
}

// LRange returns elements from start to stop in the list at key.
func (c *Cache) LRange(key string, start, stop int) ([]string, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	result := c.getShard(key).lRange(key, start, stop)
	if result == nil {
		return nil, ErrKeyNotFound
	}
	return result, nil
}

// LIndex returns the element at index in the list at key.
func (c *Cache) LIndex(key string, index int) (string, error) {
	if err := c.validateOpen(); err != nil {
		return "", err
	}
	if key == "" {
		return "", ErrKeyEmpty
	}
	elem, ok := c.getShard(key).lIndex(key, index)
	if !ok {
		return "", ErrKeyNotFound
	}
	return elem, nil
}

// LSet sets the element at index in the list at key. Returns false if out of range.
func (c *Cache) LSet(key string, index int, value string) error {
	if err := c.validateOpen(); err != nil {
		return err
	}
	if key == "" {
		return ErrKeyEmpty
	}
	if !c.getShard(key).lSet(key, index, value) {
		return ErrKeyNotFound
	}
	return nil
}

// LRem removes count occurrences of value from the list at key.
func (c *Cache) LRem(key string, count int, value string) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).lRem(key, count, value), nil
}

// LTrim keeps only elements in [start, stop] range in the list at key.
func (c *Cache) LTrim(key string, start, stop int) error {
	if err := c.validateOpen(); err != nil {
		return err
	}
	if key == "" {
		return ErrKeyEmpty
	}
	c.getShard(key).lTrim(key, start, stop)
	return nil
}

// LInsert inserts value before or after pivot in the list at key.
func (c *Cache) LInsert(key string, before bool, pivot, value string) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).lInsert(key, before, pivot, value), nil
}

// LPos returns the index of matching elements in the list at key.
func (c *Cache) LPos(key string, value string, rank, count, maxLen int) ([]int, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).lPos(key, value, rank, count, maxLen), nil
}

// --- Key management ---

// Exists reports whether key exists in the cache (any type).
func (c *Cache) Exists(key string) (bool, error) {
	if err := c.validateOpen(); err != nil {
		return false, err
	}
	if key == "" {
		return false, ErrKeyEmpty
	}
	return c.getShard(key).keyExists(key), nil
}

// Type returns the type of key (string/set/hash/list/none).
func (c *Cache) Type(key string) (byte, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).keyType(key), nil
}

// Expire sets a TTL (in seconds) on key.
func (c *Cache) Expire(key string, seconds int64) (bool, error) {
	if err := c.validateOpen(); err != nil {
		return false, err
	}
	if key == "" {
		return false, ErrKeyEmpty
	}
	return c.getShard(key).expire(key, time.Duration(seconds)*time.Second), nil
}

// ExpireAt sets an absolute Unix timestamp expiration on key.
func (c *Cache) ExpireAt(key string, timestamp int64) (bool, error) {
	if err := c.validateOpen(); err != nil {
		return false, err
	}
	if key == "" {
		return false, ErrKeyEmpty
	}
	ttl := time.Until(time.Unix(timestamp, 0))
	if ttl <= 0 {
		return false, nil
	}
	return c.getShard(key).expire(key, ttl), nil
}

// PExpire sets a TTL (in milliseconds) on key.
func (c *Cache) PExpire(key string, ms int64) (bool, error) {
	if err := c.validateOpen(); err != nil {
		return false, err
	}
	if key == "" {
		return false, ErrKeyEmpty
	}
	return c.getShard(key).expire(key, time.Duration(ms)*time.Millisecond), nil
}

// PExpireAt sets an absolute Unix timestamp expiration (in ms) on key.
func (c *Cache) PExpireAt(key string, msTimestamp int64) (bool, error) {
	if err := c.validateOpen(); err != nil {
		return false, err
	}
	if key == "" {
		return false, ErrKeyEmpty
	}
	t := time.Unix(0, msTimestamp*int64(time.Millisecond))
	ttl := time.Until(t)
	if ttl <= 0 {
		return false, nil
	}
	return c.getShard(key).expire(key, ttl), nil
}

// TTL returns the remaining time to live in seconds.
// Returns -1 if key has no expiry, -2 if key doesn't exist.
func (c *Cache) TTL(key string) (int64, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).ttlSeconds(key), nil
}

// PTTL returns the remaining time to live in milliseconds.
func (c *Cache) PTTL(key string) (int64, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).ttlMillis(key), nil
}

// Persist removes the TTL from key.
func (c *Cache) Persist(key string) (bool, error) {
	if err := c.validateOpen(); err != nil {
		return false, err
	}
	if key == "" {
		return false, ErrKeyEmpty
	}
	return c.getShard(key).persist(key), nil
}

// Keys returns all keys matching the glob-style pattern.
func (c *Cache) Keys(pattern string) ([]string, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	var matched []string
	for _, s := range c.loadShardTable().shards {
		matched = append(matched, s.(*shard).matchKeys(pattern)...)
	}
	return matched, nil
}

// --- Bitmap operations ---

// SetBit sets or clears the bit at offset. Returns the previous bit value (0 or 1).
func (c *Cache) SetBit(key string, offset int64, bit byte) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	if bit > 1 {
		return 0, ErrBitValue
	}
	if offset < 0 {
		return 0, ErrBitOverflow
	}
	return c.getShard(key).setBit(key, offset, bit)
}

// GetBit returns the bit value (0 or 1) at offset.
func (c *Cache) GetBit(key string, offset int64) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	if offset < 0 {
		return 0, ErrBitOverflow
	}
	return c.getShard(key).getBit(key, offset)
}

// BitCount counts the number of set bits in the specified byte range.
func (c *Cache) BitCount(key string, start, end int64) (int64, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).bitCount(key, start, end)
}

// BitPos finds the first bit set to bit (0 or 1) in the specified range.
func (c *Cache) BitPos(key string, bit byte, start, end int64) (int64, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).bitPos(key, bit, start, end)
}

// BitOp performs bitwise operations across multiple keys.
// op: 0=AND, 1=OR, 2=XOR, 3=NOT
func (c *Cache) BitOp(op byte, destKey string, srcKeys ...string) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if destKey == "" {
		return 0, ErrKeyEmpty
	}
	if len(srcKeys) == 0 {
		return 0, ErrBitOpArgs
	}
	return c.getShard(destKey).bitOp(op, destKey, srcKeys...)
}

// BitField executes arbitrary bit-field operations on a string value.
func (c *Cache) BitField(key string, ops []bitmap.BitFieldOp) ([]int64, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).bitField(key, ops)
}

// --- Stream operations ---

func (c *Cache) XAdd(key string, id stream.StreamID, maxlen int64, fields map[string]string) (stream.StreamID, error) {
	if err := c.validateOpen(); err != nil {
		return stream.StreamID{}, err
	}
	if key == "" {
		return stream.StreamID{}, ErrKeyEmpty
	}
	return c.getShard(key).xAdd(key, id, maxlen, fields)
}

func (c *Cache) XRead(key string, id stream.StreamID, count int64) ([]stream.StreamEntry, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).xRead(key, id, count), nil
}

func (c *Cache) XRange(key string, start, end stream.StreamID, count int64) ([]stream.StreamEntry, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).xRange(key, start, end, count), nil
}

func (c *Cache) XRevRange(key string, start, end stream.StreamID, count int64) ([]stream.StreamEntry, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).xRevRange(key, start, end, count), nil
}

func (c *Cache) XLen(key string) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).xLen(key), nil
}

func (c *Cache) XDel(key string, ids ...stream.StreamID) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).xDel(key, ids...), nil
}

func (c *Cache) XTrim(key string, maxlen int64) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).xTrim(key, maxlen), nil
}

func (c *Cache) XReadGroup(key, group, consumer string, count int64, noack bool) ([]stream.StreamEntry, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).xReadGroup(key, group, consumer, count, noack)
}

func (c *Cache) XGroupCreate(key, group string, id stream.StreamID) error {
	if err := c.validateOpen(); err != nil {
		return err
	}
	if key == "" {
		return ErrKeyEmpty
	}
	return c.getShard(key).xGroupCreate(key, group, id)
}

func (c *Cache) XGroupDestroy(key, group string) (bool, error) {
	if err := c.validateOpen(); err != nil {
		return false, err
	}
	if key == "" {
		return false, ErrKeyEmpty
	}
	return c.getShard(key).xGroupDestroy(key, group), nil
}

func (c *Cache) XGroupSetID(key, group string, id stream.StreamID) error {
	if err := c.validateOpen(); err != nil {
		return err
	}
	if key == "" {
		return ErrKeyEmpty
	}
	return c.getShard(key).xGroupSetID(key, group, id)
}

func (c *Cache) XAck(key, group string, ids ...stream.StreamID) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).xAck(key, group, ids...), nil
}

func (c *Cache) XClaim(key, group, consumer string, minIdle time.Duration, ids ...stream.StreamID) ([]stream.StreamEntry, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).xClaim(key, group, consumer, minIdle, ids...)
}

func (c *Cache) XPending(key, group string, start, end stream.StreamID, count int64, consumer string) ([]stream.PendingEntry, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).xPending(key, group, start, end, count, consumer), nil
}

func (c *Cache) XInfoStream(key string) (stream.StreamInfo, error) {
	if err := c.validateOpen(); err != nil {
		return stream.StreamInfo{}, err
	}
	if key == "" {
		return stream.StreamInfo{}, ErrKeyEmpty
	}
	return c.getShard(key).xInfoStream(key), nil
}

func (c *Cache) XInfoGroups(key string) ([]stream.GroupInfo, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).xInfoGroups(key), nil
}

func (c *Cache) XInfoConsumers(key, group string) ([]stream.ConsumerInfo, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).xInfoConsumers(key, group), nil
}

func (c *Cache) XGroupCreateConsumer(key, group, consumer string) (bool, error) {
	if err := c.validateOpen(); err != nil {
		return false, err
	}
	if key == "" {
		return false, ErrKeyEmpty
	}
	return c.getShard(key).xGroupCreateConsumer(key, group, consumer), nil
}

func (c *Cache) XGroupDelConsumer(key, group, consumer string) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).xGroupDelConsumer(key, group, consumer)
}

// --- Vector operations ---

func (c *Cache) VAdd(key, id string, vec []float32, opts vector.VAddOptions) error {
	if err := c.validateOpen(); err != nil {
		return err
	}
	if key == "" {
		return ErrKeyEmpty
	}
	return c.getShard(key).vAdd(key, id, vec, opts)
}

func (c *Cache) VRem(key string, ids ...string) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).vRem(key, ids...), nil
}

func (c *Cache) VCard(key string) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).vCard(key), nil
}

func (c *Cache) VDim(key string) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).vDim(key), nil
}

func (c *Cache) VEmb(key, id string) ([]float32, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).vEmb(key, id)
}

func (c *Cache) VGetAttr(key, id string) ([]byte, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).vGetAttr(key, id)
}

func (c *Cache) VSetAttr(key, id string, attrs []byte) error {
	if err := c.validateOpen(); err != nil {
		return err
	}
	if key == "" {
		return ErrKeyEmpty
	}
	return c.getShard(key).vSetAttr(key, id, attrs)
}

func (c *Cache) VSim(key string, query []float32, opts vector.VSimOptions) ([]vector.SearchResult, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).vSim(key, query, opts)
}

func (c *Cache) VLinks(key, id string) ([]string, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).vLinks(key, id), nil
}

func (c *Cache) VRandMember(key string, count int) ([]string, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).vRandMember(key, count), nil
}

func (c *Cache) VInfo(key string) (vector.VInfoResult, error) {
	if err := c.validateOpen(); err != nil {
		return vector.VInfoResult{}, err
	}
	if key == "" {
		return vector.VInfoResult{}, ErrKeyEmpty
	}
	return c.getShard(key).vInfo(key), nil
}

func (c *Cache) VRange(key string, start, stop int) ([]string, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).vRange(key, start, stop), nil
}

// JSONSet sets a JSON value at path in the document stored at key.
func (c *Cache) JSONSet(key, path string, value []byte) error {
	if err := c.validateOpen(); err != nil {
		return err
	}
	if key == "" {
		return ErrKeyEmpty
	}
	return c.getShard(key).jSet(key, path, value)
}

// JSONGet returns the JSON value at path from the document stored at key.
func (c *Cache) JSONGet(key, path string) ([]byte, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).jGet(key, path)
}

// JSONDel deletes a value at path from the JSON document stored at key.
func (c *Cache) JSONDel(key, path string) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).jDel(key, path)
}

// JSONType returns the type of the JSON value at path.
func (c *Cache) JSONType(key, path string) (string, error) {
	if err := c.validateOpen(); err != nil {
		return "", err
	}
	if key == "" {
		return "", ErrKeyEmpty
	}
	return c.getShard(key).jType(key, path)
}

// ZAdd adds members with scores to the sorted set at key.
func (c *Cache) ZAdd(key string, scores []float64, members []string) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).zAdd(key, scores, members)
}

// ZRem removes members from the sorted set at key.
func (c *Cache) ZRem(key string, members ...string) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).zRem(key, members...)
}

// ZCard returns the number of members in the sorted set at key.
func (c *Cache) ZCard(key string) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).zCard(key)
}

// ZScore returns the score of member in the sorted set at key.
func (c *Cache) ZScore(key, member string) (float64, bool, error) {
	if err := c.validateOpen(); err != nil {
		return 0, false, err
	}
	if key == "" {
		return 0, false, ErrKeyEmpty
	}
	return c.getShard(key).zScore(key, member)
}

// ZRank returns the rank (0-based, ascending) of member.
func (c *Cache) ZRank(key, member string) (int, bool, error) {
	if err := c.validateOpen(); err != nil {
		return 0, false, err
	}
	if key == "" {
		return 0, false, ErrKeyEmpty
	}
	return c.getShard(key).zRank(key, member)
}

// ZRevRank returns the rank (0-based, descending) of member.
func (c *Cache) ZRevRank(key, member string) (int, bool, error) {
	if err := c.validateOpen(); err != nil {
		return 0, false, err
	}
	if key == "" {
		return 0, false, ErrKeyEmpty
	}
	return c.getShard(key).zRevRank(key, member)
}

// ZRange returns members in the given rank range.
func (c *Cache) ZRange(key string, start, stop int, withScores bool) ([]zsetd.ZSetEntry, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).zRange(key, start, stop, withScores)
}

// ZRevRange returns members in the given rank range, reversed.
func (c *Cache) ZRevRange(key string, start, stop int, withScores bool) ([]zsetd.ZSetEntry, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).zRevRange(key, start, stop, withScores)
}

// ZRangeByScore returns members with scores in the given range.
func (c *Cache) ZRangeByScore(key string, min, max float64, minEx, maxEx bool, withScores bool, offset, limit int) ([]zsetd.ZSetEntry, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).zRangeByScore(key, min, max, minEx, maxEx, withScores, offset, limit)
}

// ZCount returns the number of members with scores in the given range.
func (c *Cache) ZCount(key string, min, max float64, minEx, maxEx bool) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).zCount(key, min, max, minEx, maxEx)
}

// ZIncrBy increments the score of member by increment.
func (c *Cache) ZIncrBy(key string, increment float64, member string) (float64, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).zIncrBy(key, increment, member)
}

// ZRemRangeByRank removes members in the given rank range.
func (c *Cache) ZRemRangeByRank(key string, start, stop int) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).zRemRangeByRank(key, start, stop)
}

// ZRemRangeByScore removes members with scores in the given range.
func (c *Cache) ZRemRangeByScore(key string, min, max float64, minEx, maxEx bool) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).zRemRangeByScore(key, min, max, minEx, maxEx)
}

// SetNX sets key to value only if key does not exist. Returns true if set.
func (c *Cache) SetNX(key string, value []byte, ttl time.Duration) (bool, error) {
	if err := c.validateOpen(); err != nil {
		return false, err
	}
	if key == "" {
		return false, ErrKeyEmpty
	}
	return c.getShard(key).setNX(key, value, ttl)
}

// DelIfEqual deletes key only if its value equals expected. Safe lock release.
func (c *Cache) DelIfEqual(key string, value []byte) (bool, error) {
	if err := c.validateOpen(); err != nil {
		return false, err
	}
	if key == "" {
		return false, ErrKeyEmpty
	}
	return c.getShard(key).delIfEqual(key, value)
}

// SetXX sets key to value only if key already exists. Returns true if set.
func (c *Cache) SetXX(key string, value []byte, ttl time.Duration) (bool, error) {
	if err := c.validateOpen(); err != nil {
		return false, err
	}
	if key == "" {
		return false, ErrKeyEmpty
	}
	return c.getShard(key).setXX(key, value, ttl)
}

// PFAdd adds elements to the HyperLogLog at key. Returns 1 if estimate changed.
func (c *Cache) PFAdd(key string, elems [][]byte) (int, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).pfAdd(key, elems)
}

// PFCount returns the estimated cardinality of the HyperLogLog at key.
func (c *Cache) PFCount(key string) (int64, error) {
	if err := c.validateOpen(); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, ErrKeyEmpty
	}
	return c.getShard(key).pfCount(key)
}

// PFMerge merges source HyperLogLogs into the destination key.
func (c *Cache) PFMerge(key string, sourceKeys ...string) error {
	if err := c.validateOpen(); err != nil {
		return err
	}
	if key == "" {
		return ErrKeyEmpty
	}
	return c.getShard(key).pfMerge(key, sourceKeys)
}

// JSONGrep searches all string values in the JSON document matching the regex pattern.
func (c *Cache) JSONGrep(key, pattern string) ([]jsond.GrepMatch, error) {
	if err := c.validateOpen(); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, ErrKeyEmpty
	}
	return c.getShard(key).jGrep(key, pattern)
}
