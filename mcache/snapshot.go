package mcache

import (
	"github.com/atoncooper/mmis/ds/stream"
	"github.com/atoncooper/mmis/ds/vector"
)

// KVPair is a snapshot of a single KV entry.
type KVPair struct {
	Key       string
	Value     []byte
	ExpiresAt int64 // UnixNano, 0 = no expiry
}

// HashPair is a snapshot of a hash with all its fields.
type HashPair struct {
	Key    string
	Fields map[string]string
}

// SetPair is a snapshot of a set with all its members.
type SetPair struct {
	Key     string
	Members []string
}

// ListPair is a snapshot of a list with all its elements in order.
type ListPair struct {
	Key      string
	Elements []string
}

// StreamPair is a snapshot of a stream.
type StreamPair struct {
	Key    string
	Stream *stream.Stream
}

// VectorPair is a snapshot of a vector set.
type VectorPair struct {
	Key    string
	Vector *vector.VectorSet
}

// SnapshotKV returns a snapshot of all non-expired KV entries across all shards.
func (c *Cache) SnapshotKV() []KVPair {
	if c.closed.Load() {
		return nil
	}
	var out []KVPair
	table := c.loadShardTable()
	for _, s := range table.shards {
		for _, kv := range s.(*shard).snapshotKV() {
			out = append(out, KVPair{
				Key: kv.Key, Value: kv.Value, ExpiresAt: kv.ExpiresAt,
			})
		}
	}
	for _, s := range c.rehasher.OldShards() {
		if s == nil {
			continue
		}
		for _, kv := range s.(*shard).snapshotKV() {
			out = append(out, KVPair{
				Key: kv.Key, Value: kv.Value, ExpiresAt: kv.ExpiresAt,
			})
		}
	}
	return out
}

// SnapshotHashes returns a snapshot of all hashes across all shards.
func (c *Cache) SnapshotHashes() []HashPair {
	if c.closed.Load() {
		return nil
	}
	var out []HashPair
	table := c.loadShardTable()
	for _, s := range table.shards {
		for _, h := range s.(*shard).snapshotHashes() {
			out = append(out, HashPair{Key: h.Key, Fields: h.Fields})
		}
	}
	for _, s := range c.rehasher.OldShards() {
		if s == nil {
			continue
		}
		for _, h := range s.(*shard).snapshotHashes() {
			out = append(out, HashPair{Key: h.Key, Fields: h.Fields})
		}
	}
	return out
}

// SnapshotSets returns a snapshot of all sets across all shards.
func (c *Cache) SnapshotSets() []SetPair {
	if c.closed.Load() {
		return nil
	}
	var out []SetPair
	table := c.loadShardTable()
	for _, s := range table.shards {
		for _, sp := range s.(*shard).snapshotSets() {
			out = append(out, SetPair{Key: sp.Key, Members: sp.Members})
		}
	}
	for _, s := range c.rehasher.OldShards() {
		if s == nil {
			continue
		}
		for _, sp := range s.(*shard).snapshotSets() {
			out = append(out, SetPair{Key: sp.Key, Members: sp.Members})
		}
	}
	return out
}

// SnapshotLists returns a snapshot of all lists across all shards.
func (c *Cache) SnapshotLists() []ListPair {
	if c.closed.Load() {
		return nil
	}
	var out []ListPair
	table := c.loadShardTable()
	for _, s := range table.shards {
		for _, lp := range s.(*shard).snapshotLists() {
			out = append(out, ListPair{Key: lp.Key, Elements: lp.Elements})
		}
	}
	for _, s := range c.rehasher.OldShards() {
		if s == nil {
			continue
		}
		for _, lp := range s.(*shard).snapshotLists() {
			out = append(out, ListPair{Key: lp.Key, Elements: lp.Elements})
		}
	}
	return out
}

// SnapshotVectors returns a snapshot of all vector sets across all shards.
func (c *Cache) SnapshotVectors() []VectorPair {
	if c.closed.Load() {
		return nil
	}
	var out []VectorPair
	table := c.loadShardTable()
	for _, s := range table.shards {
		for _, vp := range s.(*shard).snapshotVectors() {
			out = append(out, VectorPair{Key: vp.Key, Vector: vp.Vector})
		}
	}
	for _, s := range c.rehasher.OldShards() {
		if s == nil {
			continue
		}
		for _, vp := range s.(*shard).snapshotVectors() {
			out = append(out, VectorPair{Key: vp.Key, Vector: vp.Vector})
		}
	}
	return out
}

// SnapshotStreams returns a snapshot of all streams across all shards.
func (c *Cache) SnapshotStreams() []StreamPair {
	if c.closed.Load() {
		return nil
	}
	var out []StreamPair
	table := c.loadShardTable()
	for _, s := range table.shards {
		for _, sp := range s.(*shard).snapshotStreams() {
			out = append(out, StreamPair{Key: sp.Key, Stream: sp.Stream})
		}
	}
	for _, s := range c.rehasher.OldShards() {
		if s == nil {
			continue
		}
		for _, sp := range s.(*shard).snapshotStreams() {
			out = append(out, StreamPair{Key: sp.Key, Stream: sp.Stream})
		}
	}
	return out
}
