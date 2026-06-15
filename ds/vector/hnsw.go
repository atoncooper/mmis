package vector

import (
	"container/heap"
	"math"
	"math/rand"
	"sync"
)

// hnswNode is a single element in the HNSW graph.
type hnswNode struct {
	id        string
	vec       []float32 // stored in quantized form
	level     int
	neighbors [][]string // [level][neighborIDs...]
	attrs     []byte     // JSON attributes
}

// hnswIndex is a Hierarchical Navigable Small World graph for ANN search.
type hnswIndex struct {
	mu   sync.RWMutex
	cfg  HNSWConfig
	dist func(a, b []float32) float32

	ml       float32 // level generation normalizer: 1/ln(M)
	ep       string  // entry point ID
	maxLevel int
	nodes    map[string]*hnswNode
}

func newHNSWIndex(cfg HNSWConfig, dist func(a, b []float32) float32) *hnswIndex {
	if cfg.M < 4 {
		cfg.M = 4
	}
	if cfg.M > 96 {
		cfg.M = 96
	}
	if cfg.EfConstruction < 100 {
		cfg.EfConstruction = 100
	}
	if cfg.EfDefault < 10 {
		cfg.EfDefault = 10
	}
	return &hnswIndex{
		cfg:   cfg,
		dist:  dist,
		ml:    1.0 / float32(math.Log(float64(cfg.M))),
		nodes: make(map[string]*hnswNode),
	}
}

// randomLevel generates a level using the HNSW level distribution.
func (h *hnswIndex) randomLevel() int {
	r := rand.Float32()
	l := int(-math.Log(float64(r)) * float64(h.ml))
	if l < 0 {
		l = 0
	}
	return l
}

// Insert adds a node to the HNSW graph.
func (h *hnswIndex) Insert(id string, vec []float32, level int, attrs []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if existing, ok := h.nodes[id]; ok {
		existing.vec = vec
		existing.attrs = attrs
		// Re-insert into graph with possibly different level.
		h.removeFromGraph(id)
	}

	if level < 0 {
		level = h.randomLevel()
	}

	node := &hnswNode{
		id:        id,
		vec:       vec,
		level:     level,
		neighbors: make([][]string, level+1),
		attrs:     attrs,
	}
	for i := range node.neighbors {
		node.neighbors[i] = make([]string, 0, h.cfg.M)
	}
	h.nodes[id] = node

	ep := h.ep
	if ep == "" {
		h.ep = id
		h.maxLevel = level
		return
	}

	maxL := h.maxLevel
	epID := ep

	// Traverse from top layer down to node's level+1.
	for lc := maxL; lc > level; lc-- {
		epID = h.searchLayer(vec, epID, 1, lc)[0]
	}

	// Insert into layers from min(level, maxL) down to 0.
	for lc := level; lc >= 0; lc-- {
		if lc > maxL {
			continue
		}
		candidates := h.searchLayer(vec, epID, h.cfg.EfConstruction, lc)
		// Select M nearest neighbours.
		m := h.cfg.M
		if lc == 0 {
			m = 2 * h.cfg.M
		}
		if len(candidates) > m {
			candidates = candidates[:m]
		}
		// Add bidirectional edges.
		for _, cid := range candidates {
			h.addEdge(id, cid, lc)
			h.addEdge(cid, id, lc)
		}
	}

	if level > h.maxLevel {
		h.maxLevel = level
		h.ep = id
	}
}

func (h *hnswIndex) removeFromGraph(id string) {
	node, ok := h.nodes[id]
	if !ok {
		return
	}
	for lc := 0; lc < len(node.neighbors); lc++ {
		for _, nid := range node.neighbors[lc] {
			if n, ok2 := h.nodes[nid]; ok2 {
				if lc < len(n.neighbors) {
					n.neighbors[lc] = removeStr(n.neighbors[lc], id)
				}
			}
		}
	}
	// Reset entry point if needed.
	if h.ep == id {
		h.ep = ""
		for nid := range h.nodes {
			if nid != id {
				h.ep = nid
				break
			}
		}
	}
	delete(h.nodes, id)
}

func (h *hnswIndex) addEdge(from, to string, level int) {
	fn := h.nodes[from]
	tn := h.nodes[to]
	if fn == nil || tn == nil {
		return
	}
	if level >= len(fn.neighbors) {
		return
	}
	// Avoid duplicates.
	for _, n := range fn.neighbors[level] {
		if n == to {
			return
		}
	}
	fn.neighbors[level] = append(fn.neighbors[level], to)
	// Prune to M (or 2*M at level 0).
	maxEdges := h.cfg.M
	if level == 0 {
		maxEdges = 2 * h.cfg.M
	}
	if len(fn.neighbors[level]) > maxEdges {
		// Keep closest M based on distance to from's vector.
		var pairs []pair
		for _, nid := range fn.neighbors[level] {
			nn := h.nodes[nid]
			if nn == nil {
				continue
			}
			pairs = append(pairs, pair{nid, h.dist(fn.vec, nn.vec)})
		}
		// Sort by distance ascending, keep maxEdges.
		sortPairs(pairs)
		fn.neighbors[level] = make([]string, 0, maxEdges)
		for i := 0; i < len(pairs) && i < maxEdges; i++ {
			fn.neighbors[level] = append(fn.neighbors[level], pairs[i].id)
		}
	}
}

func sortPairs(p []pair) {
	for i := 1; i < len(p); i++ {
		for j := i; j > 0 && p[j].dist < p[j-1].dist; j-- {
			p[j], p[j-1] = p[j-1], p[j]
		}
	}
}

// searchLayer performs k-nearest-neighbour search within a single layer.
func (h *hnswIndex) searchLayer(q []float32, ep string, ef, level int) []string {
	visited := map[string]bool{ep: true}

	candidates := &candidateHeap{maxHeap: false}
	results := &candidateHeap{maxHeap: true}
	heap.Init(candidates)
	heap.Init(results)

	epNode := h.nodes[ep]
	if epNode == nil {
		return nil
	}
	epDist := h.dist(q, epNode.vec)
	heap.Push(candidates, candidate{id: ep, dist: epDist})
	heap.Push(results, candidate{id: ep, dist: epDist})

	for candidates.Len() > 0 {
		c := heap.Pop(candidates).(candidate)
		// If the closest candidate is farther than the farthest result, stop.
		if results.Len() >= ef {
			worst := heap.Pop(results).(candidate)
			if c.dist > worst.dist {
				heap.Push(results, worst)
				break
			}
			heap.Push(results, worst)
		}

		node := h.nodes[c.id]
		if node == nil || level >= len(node.neighbors) {
			continue
		}
		for _, nid := range node.neighbors[level] {
			if visited[nid] {
				continue
			}
			visited[nid] = true
			nn := h.nodes[nid]
			if nn == nil {
				continue
			}
			d := h.dist(q, nn.vec)
			if results.Len() < ef || d < results.items[0].dist {
				heap.Push(candidates, candidate{id: nid, dist: d})
				heap.Push(results, candidate{id: nid, dist: d})
				if results.Len() > ef {
					heap.Pop(results)
				}
			}
		}
	}

	// Drain results (max-heap, so reverse).
	ids := make([]string, results.Len())
	for i := len(ids) - 1; i >= 0; i-- {
		ids[i] = heap.Pop(results).(candidate).id
	}
	return ids
}

// Search performs k-NN search across the HNSW graph.
func (h *hnswIndex) Search(q []float32, k, ef int) []SearchResult {
	if ef < k {
		ef = k
	}
	h.mu.RLock()
	defer h.mu.RUnlock()

	if h.ep == "" {
		return nil
	}

	epID := h.ep
	epNode := h.nodes[epID]
	if epNode == nil {
		return nil
	}
	epDist := h.dist(q, epNode.vec)

	// Descend from top layer.
	for lc := h.maxLevel; lc > 0; lc-- {
		changed := true
		for changed {
			changed = false
			for _, nid := range h.nodes[epID].neighbors[lc] {
				nn := h.nodes[nid]
				if nn == nil {
					continue
				}
				d := h.dist(q, nn.vec)
				if d < epDist {
					epDist = d
					epID = nid
					changed = true
				}
			}
		}
	}

	// Search layer 0 with ef.
	candidates := h.searchLayer(q, epID, ef, 0)
	if len(candidates) > k {
		candidates = candidates[:k]
	}

	results := make([]SearchResult, 0, len(candidates))
	for _, cid := range candidates {
		n := h.nodes[cid]
		if n == nil {
			continue
		}
		results = append(results, SearchResult{
			ID:         cid,
			Score:      h.dist(q, n.vec),
			Attributes: n.attrs,
		})
	}
	return results
}

// SearchWithFilter performs k-NN search with an attribute filter.
func (h *hnswIndex) SearchWithFilter(q []float32, k, ef int, filterExpr string, eval func(attrs []byte, expr string) bool) []SearchResult {
	if ef < k {
		ef = k
	}
	filterEF := ef
	if filterExpr != "" {
		filterEF = ef * 100 // explore more to satisfy filter
	}

	h.mu.RLock()
	defer h.mu.RUnlock()

	if h.ep == "" {
		return nil
	}

	epID := h.ep
	epNode := h.nodes[epID]
	if epNode == nil {
		return nil
	}
	epDist := h.dist(q, epNode.vec)

	// Greedy descent.
	for lc := h.maxLevel; lc > 0; lc-- {
		changed := true
		for changed {
			changed = false
			for _, nid := range h.nodes[epID].neighbors[lc] {
				nn := h.nodes[nid]
				if nn == nil {
					continue
				}
				d := h.dist(q, nn.vec)
				if d < epDist {
					epDist = d
					epID = nid
					changed = true
				}
			}
		}
	}

	// Search layer 0 with filtering.
	candidates := h.searchLayer(q, epID, filterEF, 0)

	// Apply filter and take top K.
	var results []SearchResult
	for _, cid := range candidates {
		n := h.nodes[cid]
		if n == nil {
			continue
		}
		if filterExpr != "" {
			if !eval(n.attrs, filterExpr) {
				continue
			}
		}
		results = append(results, SearchResult{
			ID:         cid,
			Score:      h.dist(q, n.vec),
			Attributes: n.attrs,
		})
		if len(results) >= k {
			break
		}
	}
	return results
}

// Delete removes a node from the graph.
func (h *hnswIndex) Delete(id string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.removeFromGraph(id)
}

// Len returns the number of nodes.
func (h *hnswIndex) Len() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.nodes)
}

// GetNode returns a node's vector and attributes.
func (h *hnswIndex) GetNode(id string) ([]float32, []byte, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	n, ok := h.nodes[id]
	if !ok {
		return nil, nil, false
	}
	return n.vec, n.attrs, true
}

// GetNeighbors returns a node's neighbours at level 0.
func (h *hnswIndex) GetNeighbors(id string) []string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	n, ok := h.nodes[id]
	if !ok || len(n.neighbors) == 0 {
		return nil
	}
	out := make([]string, len(n.neighbors[0]))
	copy(out, n.neighbors[0])
	return out
}

// GetAllNodes returns all node IDs.
func (h *hnswIndex) GetAllNodes() []string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	ids := make([]string, 0, len(h.nodes))
	for id := range h.nodes {
		ids = append(ids, id)
	}
	return ids
}

// MaxLevel returns the current maximum level.
func (h *hnswIndex) MaxLevel() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.maxLevel
}

// candidate and candidateHeap for priority queue in HNSW search.
type candidate struct {
	id   string
	dist float32
}

type candidateHeap struct {
	items   []candidate
	maxHeap bool
}

func (h candidateHeap) Len() int { return len(h.items) }

func (h candidateHeap) Less(i, j int) bool {
	if h.maxHeap {
		return h.items[i].dist > h.items[j].dist
	}
	return h.items[i].dist < h.items[j].dist
}

func (h candidateHeap) Swap(i, j int) { h.items[i], h.items[j] = h.items[j], h.items[i] }

func (h *candidateHeap) Push(x any) { h.items = append(h.items, x.(candidate)) }

func (h *candidateHeap) Pop() any {
	old := h.items
	n := len(old)
	x := old[n-1]
	h.items = old[:n-1]
	return x
}

type pair struct {
	id   string
	dist float32
}

func removeStr(s []string, v string) []string {
	for i, x := range s {
		if x == v {
			return append(s[:i], s[i+1:]...)
		}
	}
	return s
}
