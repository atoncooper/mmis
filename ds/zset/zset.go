// Package zset implements a Redis-compatible Sorted Set using a skip list
// backed by a hash table for O(1) score lookups.
package zset

import (
	"math"
	"math/rand"
	"strconv"
	"strings"
	"sync"
)

const (
	zslMaxLevel = 32
	zslP        = 0.25
)

// ZSet is a sorted set: unique members with scores, ordered by score.
type ZSet struct {
	mu     sync.RWMutex
	dict   map[string]float64
	header *zslNode // sentinel header node (no member/score)
	tail   *zslNode
	level  int  // current max level of header
	count  int
}

type zslNode struct {
	member   string
	score    float64
	backward *zslNode
	level    []zslLevel
}

type zslLevel struct {
	forward *zslNode
	span    int
}

// New creates an empty sorted set.
func New() *ZSet {
	h := &zslNode{level: make([]zslLevel, zslMaxLevel)}
	return &ZSet{dict: make(map[string]float64), header: h, level: 1}
}

func randomLevel() int {
	lvl := 1
	for rand.Float64() < zslP && lvl < zslMaxLevel {
		lvl++
	}
	return lvl
}

func (z *ZSet) zslInsert(score float64, member string) *zslNode {
	var update [zslMaxLevel]*zslNode
	var rank [zslMaxLevel]int
	x := z.header
	for i := z.level - 1; i >= 0; i-- {
		if i == z.level-1 {
			rank[i] = 0
		} else {
			rank[i] = rank[i+1]
		}
		for x.level[i].forward != nil &&
			(x.level[i].forward.score < score ||
				(x.level[i].forward.score == score && x.level[i].forward.member < member)) {
			rank[i] += x.level[i].span
			x = x.level[i].forward
		}
		update[i] = x
	}

	lvl := randomLevel()
	if lvl > z.level {
		for i := z.level; i < lvl; i++ {
			rank[i] = 0
			update[i] = z.header
			update[i].level[i].span = z.count
		}
		z.level = lvl
	}

	node := &zslNode{member: member, score: score, level: make([]zslLevel, lvl)}
	for i := 0; i < lvl; i++ {
		node.level[i].forward = update[i].level[i].forward
		update[i].level[i].forward = node
		node.level[i].span = update[i].level[i].span - (rank[0] - rank[i])
		update[i].level[i].span = (rank[0] - rank[i]) + 1
	}
	for i := lvl; i < z.level; i++ {
		update[i].level[i].span++
	}
	if update[0] != z.header {
		node.backward = update[0]
	}
	if node.level[0].forward != nil {
		node.level[0].forward.backward = node
	} else {
		z.tail = node
	}
	z.count++
	return node
}

func (z *ZSet) zslDeleteNode(node *zslNode, update [zslMaxLevel]*zslNode) {
	for i := 0; i < z.level; i++ {
		if update[i].level[i].forward == node {
			update[i].level[i].span += node.level[i].span - 1
			update[i].level[i].forward = node.level[i].forward
		} else {
			update[i].level[i].span--
		}
	}
	if node.level[0].forward != nil {
		node.level[0].forward.backward = node.backward
	} else {
		z.tail = node.backward
	}
	for z.level > 1 && z.header.level[z.level-1].forward == nil {
		z.level--
	}
	z.count--
}

func (z *ZSet) zslDelete(score float64, member string) bool {
	var update [zslMaxLevel]*zslNode
	x := z.header
	for i := z.level - 1; i >= 0; i-- {
		for x.level[i].forward != nil &&
			(x.level[i].forward.score < score ||
				(x.level[i].forward.score == score && x.level[i].forward.member < member)) {
			x = x.level[i].forward
		}
		update[i] = x
	}
	x = x.level[0].forward
	if x != nil && x.score == score && x.member == member {
		z.zslDeleteNode(x, update)
		return true
	}
	return false
}

func (z *ZSet) zslGetRank(score float64, member string) int {
	rank := 0
	x := z.header
	for i := z.level - 1; i >= 0; i-- {
		for x.level[i].forward != nil &&
			(x.level[i].forward.score < score ||
				(x.level[i].forward.score == score && x.level[i].forward.member <= member)) {
			rank += x.level[i].span
			x = x.level[i].forward
		}
		if x.member == member {
			return rank
		}
	}
	return 0
}

func (z *ZSet) zslGetElementByRank(rank int) *zslNode {
	traversed := 0
	x := z.header
	for i := z.level - 1; i >= 0; i-- {
		for x.level[i].forward != nil && traversed+x.level[i].span <= rank {
			traversed += x.level[i].span
			x = x.level[i].forward
		}
		if traversed == rank {
			return x
		}
	}
	return nil
}

func (z *ZSet) zslDeleteRangeByRank(start, stop int) int {
	if start < 0 {
		start = z.count + start
	}
	if stop < 0 {
		stop = z.count + stop
	}
	if start < 0 {
		start = 0
	}
	if stop < 0 {
		stop = 0
	}
	if start > stop || start >= z.count {
		return 0
	}
	if stop >= z.count {
		stop = z.count - 1
	}

	traversed := 0
	var update [zslMaxLevel]*zslNode
	x := z.header
	for i := z.level - 1; i >= 0; i-- {
		for x.level[i].forward != nil && traversed+x.level[i].span <= start {
			traversed += x.level[i].span
			x = x.level[i].forward
		}
		update[i] = x
	}
	removed := 0
	node := x.level[0].forward
	for traversed <= stop && node != nil {
		next := node.level[0].forward
		delete(z.dict, node.member)
		z.zslDeleteNode(node, update)
		removed++
		traversed++
		node = next
	}
	return removed
}

func (z *ZSet) zslDeleteRangeByScore(min, max float64, minEx, maxEx bool) int {
	var update [zslMaxLevel]*zslNode
	x := z.header
	for i := z.level - 1; i >= 0; i-- {
		for x.level[i].forward != nil {
			sc := x.level[i].forward.score
			if sc < min || (minEx && sc == min) {
				x = x.level[i].forward
			} else {
				break
			}
		}
		update[i] = x
	}
	x = x.level[0].forward
	removed := 0
	for x != nil {
		if x.score > max || (maxEx && x.score == max) {
			break
		}
		next := x.level[0].forward
		delete(z.dict, x.member)
		z.zslDeleteNode(x, update)
		x = next
		removed++
	}
	return removed
}

func (z *ZSet) zslFirstInRange(min, max float64, minEx, maxEx bool) *zslNode {
	x := z.header
	for i := z.level - 1; i >= 0; i-- {
		for x.level[i].forward != nil {
			sc := x.level[i].forward.score
			if sc < min || (minEx && sc == min) {
				x = x.level[i].forward
			} else {
				break
			}
		}
	}
	x = x.level[0].forward
	if x != nil && (x.score > max || (maxEx && x.score == max)) {
		return nil
	}
	return x
}

func (z *ZSet) zslLastInRange(min, max float64, minEx, maxEx bool) *zslNode {
	x := z.header
	for i := z.level - 1; i >= 0; i-- {
		for x.level[i].forward != nil {
			sc := x.level[i].forward.score
			if sc > max || (maxEx && sc == max) {
				break
			}
			x = x.level[i].forward
		}
	}
	if x == z.header {
		return nil
	}
	if x.score > max || (maxEx && x.score == max) || x.score < min || (minEx && x.score == min) {
		return nil
	}
	return x
}

func parseScoreRange(s string) (val float64, exclusive bool) {
	if strings.HasPrefix(s, "(") {
		exclusive = true
		s = s[1:]
	}
	if s == "-inf" {
		return math.Inf(-1), false
	}
	if s == "+inf" {
		return math.Inf(1), false
	}
	v, _ := strconv.ParseFloat(s, 64)
	return v, exclusive
}

// ── Public API ────────────────────────────────────────────────────────────────

func (z *ZSet) Add(score float64, member string) int {
	z.mu.Lock()
	defer z.mu.Unlock()
	if old, ok := z.dict[member]; ok {
		if old == score {
			return 0
		}
		z.zslDelete(old, member)
	}
	z.dict[member] = score
	z.zslInsert(score, member)
	return 1
}

func (z *ZSet) Rem(members ...string) int {
	z.mu.Lock()
	defer z.mu.Unlock()
	n := 0
	for _, m := range members {
		score, ok := z.dict[m]
		if !ok {
			continue
		}
		z.zslDelete(score, m)
		delete(z.dict, m)
		n++
	}
	return n
}

func (z *ZSet) Card() int {
	z.mu.RLock()
	defer z.mu.RUnlock()
	return z.count
}

func (z *ZSet) Score(member string) (float64, bool) {
	z.mu.RLock()
	defer z.mu.RUnlock()
	s, ok := z.dict[member]
	return s, ok
}

func (z *ZSet) Rank(member string) (int, bool) {
	z.mu.RLock()
	defer z.mu.RUnlock()
	score, ok := z.dict[member]
	if !ok {
		return 0, false
	}
	rank := z.zslGetRank(score, member)
	return rank - 1, true
}

func (z *ZSet) RevRank(member string) (int, bool) {
	z.mu.RLock()
	defer z.mu.RUnlock()
	score, ok := z.dict[member]
	if !ok {
		return 0, false
	}
	rank := z.zslGetRank(score, member)
	return z.count - rank, true
}

func (z *ZSet) Range(start, stop int, withScores bool) []ZSetEntry {
	z.mu.RLock()
	defer z.mu.RUnlock()
	return z.rangeCommon(start, stop, withScores, false)
}

func (z *ZSet) RevRange(start, stop int, withScores bool) []ZSetEntry {
	z.mu.RLock()
	defer z.mu.RUnlock()
	return z.rangeCommon(start, stop, withScores, true)
}

func (z *ZSet) rangeCommon(start, stop int, withScores, rev bool) []ZSetEntry {
	if z.count == 0 {
		return nil
	}
	if start < 0 {
		start = z.count + start
	}
	if stop < 0 {
		stop = z.count + stop
	}
	if start < 0 {
		start = 0
	}
	if stop < 0 {
		start = 0
	}
	if rev {
		start, stop = stop, start
		if start < 0 {
			start = 0
		}
		if stop >= z.count {
			stop = z.count - 1
		}
	}
	if start > stop || start >= z.count {
		return nil
	}
	if stop >= z.count {
		stop = z.count - 1
	}

	size := stop - start + 1
	if size < 0 {
		return nil
	}
	result := make([]ZSetEntry, 0, size)
	node := z.zslGetElementByRank(start + 1)
	if node == nil {
		return nil
	}
	dir := 1
	next := func(n *zslNode) *zslNode { return n.level[0].forward }
	if rev {
		node = z.zslGetElementByRank(stop + 1)
		if node == nil {
			return nil
		}
		dir = -1
		next = func(n *zslNode) *zslNode { return n.backward }
	}
	for i := 0; i < size && node != nil; i++ {
		e := ZSetEntry{Member: node.member}
		if withScores {
			e.Score = node.score
		}
		result = append(result, e)
		node = next(node)
	}
	_ = dir
	return result
}

type ZSetEntry struct {
	Member string  `json:"member"`
	Score  float64 `json:"score,omitempty"`
}

func (z *ZSet) RangeByScore(min, max float64, minEx, maxEx bool, withScores bool, offset, limit int) []ZSetEntry {
	z.mu.RLock()
	defer z.mu.RUnlock()
	node := z.zslFirstInRange(min, max, minEx, maxEx)
	var result []ZSetEntry
	skipped := 0
	for node != nil {
		if node.score > max || (maxEx && node.score == max) {
			break
		}
		if skipped < offset {
			skipped++
			node = node.level[0].forward
			continue
		}
		if limit > 0 && len(result) >= limit {
			break
		}
		e := ZSetEntry{Member: node.member}
		if withScores {
			e.Score = node.score
		}
		result = append(result, e)
		node = node.level[0].forward
	}
	return result
}

func (z *ZSet) RevRangeByScore(max, min float64, maxEx, minEx bool, withScores bool, offset, limit int) []ZSetEntry {
	z.mu.RLock()
	defer z.mu.RUnlock()
	node := z.zslLastInRange(min, max, minEx, maxEx)
	var result []ZSetEntry
	skipped := 0
	for node != nil {
		if node.score < min || (minEx && node.score == min) {
			break
		}
		if skipped < offset {
			skipped++
			node = node.backward
			continue
		}
		if limit > 0 && len(result) >= limit {
			break
		}
		e := ZSetEntry{Member: node.member}
		if withScores {
			e.Score = node.score
		}
		result = append(result, e)
		node = node.backward
	}
	return result
}

func (z *ZSet) Count(min, max float64, minEx, maxEx bool) int {
	z.mu.RLock()
	defer z.mu.RUnlock()
	count := 0
	node := z.zslFirstInRange(min, max, minEx, maxEx)
	for node != nil {
		if node.score > max || (maxEx && node.score == max) {
			break
		}
		count++
		node = node.level[0].forward
	}
	return count
}

func (z *ZSet) IncrBy(increment float64, member string) (float64, error) {
	z.mu.Lock()
	defer z.mu.Unlock()
	if old, ok := z.dict[member]; ok {
		newScore := old + increment
		z.zslDelete(old, member)
		z.dict[member] = newScore
		z.zslInsert(newScore, member)
		return newScore, nil
	}
	z.dict[member] = increment
	z.zslInsert(increment, member)
	return increment, nil
}

func (z *ZSet) RemRangeByRank(start, stop int) int {
	z.mu.Lock()
	defer z.mu.Unlock()
	return z.zslDeleteRangeByRank(start, stop)
}

func (z *ZSet) RemRangeByScore(min, max float64, minEx, maxEx bool) int {
	z.mu.Lock()
	defer z.mu.Unlock()
	return z.zslDeleteRangeByScore(min, max, minEx, maxEx)
}
