package vector

import (
	"fmt"
	"math/rand"
	"sync"
)

// VectorSet is a Redis Vector Set-compatible data type.
// It wraps an HNSW index with quantization and optional dimensionality reduction.
type VectorSet struct {
	mu     sync.RWMutex
	cfg    VectorSetConfig
	idx    *hnswIndex
	quant  Quantizer
	dim    int // effective dimension (after reduction)
	origDim int // original dimension (before reduction)
	reduce *ProjectionMatrix
}

// New creates a new VectorSet with the given configuration and original dimension.
func New(dim int, cfg VectorSetConfig) *VectorSet {
	qt := cfg.Quant
	if qt == "" {
		qt = QuantQ8
	}
	quant := NewQuantizer(qt)
	dist := DistanceFunc(cfg.Metric)
	idx := newHNSWIndex(cfg.HNSW, dist)

	vs := &VectorSet{
		cfg:     cfg,
		idx:     idx,
		quant:   quant,
		dim:     dim,
		origDim: dim,
	}
	if cfg.Reduce.Enabled && cfg.Reduce.TargetDim > 0 && cfg.Reduce.TargetDim < dim {
		vs.reduce = NewProjectionMatrix(dim, cfg.Reduce.TargetDim, rand.Int63())
		if vs.reduce != nil {
			vs.dim = cfg.Reduce.TargetDim
			vs.cfg.Reduce.OrigDim = dim
		}
	}
	return vs
}

// Add inserts or updates a vector element.
func (vs *VectorSet) Add(id string, vec []float32, opts VAddOptions) error {
	if len(vec) != vs.origDim {
		return fmt.Errorf("vector dimension mismatch: got %d, expected %d", len(vec), vs.origDim)
	}

	// Apply dimensionality reduction if configured.
	if vs.reduce != nil {
		vec = vs.reduce.Reduce(vec)
	}

	// Quantize for storage.
	var storedVec []float32
	if opts.NoQuant || (opts.Quant == "" && vs.cfg.Quant == QuantFP32) {
		storedVec = make([]float32, len(vec))
		copy(storedVec, vec)
	} else {
		// Quantize and decode back for accurate distance computation.
		data := vs.quant.Encode(vec)
		storedVec = vs.quant.Decode(data)
	}

	// Build attributes from opts.
	var attrs []byte
	if opts.SetAttr != nil {
		attrs = opts.SetAttr
	}

	vs.mu.Lock()
	defer vs.mu.Unlock()
	vs.idx.Insert(id, storedVec, -1, attrs) // -1 = random level
	return nil
}

// Remove deletes elements from the vector set.
func (vs *VectorSet) Remove(ids ...string) int {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	count := 0
	for _, id := range ids {
		if _, ok := vs.idx.nodes[id]; ok {
			vs.idx.removeFromGraph(id)
			count++
		}
	}
	return count
}

// Card returns the number of elements.
func (vs *VectorSet) Card() int {
	return vs.idx.Len()
}

// Dim returns the effective dimension (after reduction, if configured).
func (vs *VectorSet) Dim() int {
	return vs.dim
}

// Emb returns the (decompressed) vector for an element.
func (vs *VectorSet) Emb(id string) ([]float32, error) {
	vec, _, ok := vs.idx.GetNode(id)
	if !ok {
		return nil, fmt.Errorf("element not found: %s", id)
	}
	return vec, nil
}

// GetAttr returns the JSON attributes for an element.
func (vs *VectorSet) GetAttr(id string) ([]byte, error) {
	_, attrs, ok := vs.idx.GetNode(id)
	if !ok {
		return nil, fmt.Errorf("element not found: %s", id)
	}
	return attrs, nil
}

// SetAttr replaces the JSON attributes for an element.
func (vs *VectorSet) SetAttr(id string, attrs []byte) error {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	n, ok := vs.idx.nodes[id]
	if !ok {
		return fmt.Errorf("element not found: %s", id)
	}
	n.attrs = attrs
	return nil
}

// Sim performs similarity search.
func (vs *VectorSet) Sim(query []float32, opts VSimOptions) ([]SearchResult, error) {
	if vs.reduce != nil {
		if len(query) != vs.origDim {
			return nil, fmt.Errorf("query dimension mismatch: got %d, expected %d", len(query), vs.origDim)
		}
		query = vs.reduce.Reduce(query)
	} else if len(query) != vs.dim {
		return nil, fmt.Errorf("query dimension mismatch: got %d, expected %d", len(query), vs.dim)
	}

	ef := opts.EF
	if ef <= 0 {
		ef = vs.cfg.HNSW.EfDefault
	}

	if opts.Filter != "" {
		f := ParseFilter(opts.Filter)
		results := vs.idx.SearchWithFilter(query, opts.K, ef, opts.Filter, func(attrs []byte, expr string) bool {
			return f.Evaluate(attrs)
		})
		return results, nil
	}

	return vs.idx.Search(query, opts.K, ef), nil
}

// Links returns the level-0 neighbours of an element.
func (vs *VectorSet) Links(id string) []string {
	return vs.idx.GetNeighbors(id)
}

// RandMember returns random element IDs.
func (vs *VectorSet) RandMember(count int) []string {
	all := vs.idx.GetAllNodes()
	if len(all) == 0 {
		return nil
	}
	if count > len(all) {
		count = len(all)
	}
	rand.Shuffle(len(all), func(i, j int) {
		all[i], all[j] = all[j], all[i]
	})
	return all[:count]
}

// Info returns metadata about the vector set.
func (vs *VectorSet) Info() VInfoResult {
	return VInfoResult{
		Card:      vs.Card(),
		Dim:       vs.dim,
		QuantType: vs.cfg.Quant,
		Metric:    vs.cfg.Metric,
		HNSWM:     vs.cfg.HNSW.M,
		MaxLevel:  vs.idx.MaxLevel(),
		Reduced:   vs.reduce != nil,
		OrigDim:   vs.origDim,
	}
}

// Config returns the configuration.
func (vs *VectorSet) Config() VectorSetConfig {
	return vs.cfg
}

// Range returns element IDs in lexicographic order within [start, stop].
func (vs *VectorSet) Range(start, stop int) []string {
	all := vs.idx.GetAllNodes()
	if start < 0 {
		start = len(all) + start
	}
	if stop < 0 {
		stop = len(all) + stop
	}
	if start < 0 {
		start = 0
	}
	if stop >= len(all) {
		stop = len(all) - 1
	}
	if start > stop {
		return nil
	}
	return all[start : stop+1]
}
