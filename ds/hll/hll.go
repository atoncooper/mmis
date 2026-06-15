// Package hll implements a Redis-compatible HyperLogLog for cardinality estimation.
// Uses 16384 x 6-bit registers (12KB) in dense-only encoding.
package hll

import (
	"hash/maphash"
	"math"
	"math/bits"
	"sync"
)

var hllSeed = maphash.MakeSeed()

func hash(data []byte) uint64 {
	return maphash.Bytes(hllSeed, data)
}

const (
	hllRegs     = 16384                  // 2^14 registers
	hllBits     = 6                      // bits per register
	hllDenseLen = hllRegs * hllBits / 8 // 12288 bytes
)

// HLL is a HyperLogLog cardinality estimator.
type HLL struct {
	mu   sync.RWMutex
	regs []byte // 12288 bytes, 16384 x 6-bit registers
}

// New creates an empty HLL.
func New() *HLL {
	return &HLL{regs: make([]byte, hllDenseLen)}
}

// Add inserts an element. Returns true if the estimate may have changed.
func (h *HLL) Add(elem []byte) bool {
	return h.add(hash(elem))
}

// AddString inserts a string element.
func (h *HLL) AddString(s string) bool {
	return h.add(hash([]byte(s)))
}

func (h *HLL) add(hv uint64) bool {
	idx := hv & (hllRegs - 1)
	rho := byte(bits.TrailingZeros64(hv>>14) + 1)
	if rho > 62 { rho = 62 }
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.set(int(idx), rho)
}

func (h *HLL) set(idx int, val byte) bool {
	off := (idx * hllBits) >> 3
	shift := uint(idx*hllBits) & 7
	var old byte
	if shift <= 2 {
		old = (h.regs[off] >> shift) & 0x3F
		if val <= old { return false }
		h.regs[off] = (h.regs[off] & ^(byte(0x3F)<<shift)) | (val << shift)
	} else {
		old = ((h.regs[off] >> shift) | (h.regs[off+1] << (8 - shift))) & 0x3F
		if val <= old { return false }
		h.regs[off] = (h.regs[off] & ^(byte(0x3F)<<shift)) | (val << shift)
		h.regs[off+1] = (h.regs[off+1] & ^(byte(0x3F)>>(8-shift))) | (val >> (8 - shift))
	}
	return true
}

func (h *HLL) get(idx int) byte {
	off := (idx * hllBits) >> 3
	shift := uint(idx*hllBits) & 7
	if shift <= 2 {
		return (h.regs[off] >> shift) & 0x3F
	}
	return ((h.regs[off] >> shift) | (h.regs[off+1] << (8 - shift))) & 0x3F
}

// Count returns the estimated cardinality.
func (h *HLL) Count() int64 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return estimate(h.regs)
}

func estimate(regs []byte) int64 {
	const m = float64(hllRegs)
	var sum, zeros float64
	for i := 0; i < hllRegs; i++ {
		off := (i * hllBits) >> 3
		shift := uint(i*hllBits) & 7
		var v byte
		if shift <= 2 {
			v = (regs[off] >> shift) & 0x3F
		} else {
			v = ((regs[off] >> shift) | (regs[off+1] << (8 - shift))) & 0x3F
		}
		sum += 1.0 / math.Pow(2.0, float64(v))
		if v == 0 { zeros++ }
	}
	alpha := 0.7213 / (1.0 + 1.079/m)
	raw := alpha * m * m / sum
	if raw <= 2.5*m && zeros > 0 {
		return int64(math.Round(m * math.Log(m/zeros)))
	}
	return int64(math.Round(raw))
}

// Merge combines another HLL into this one (max per register).
func (h *HLL) Merge(other *HLL) int64 {
	if other == nil { return h.Count() }
	h.mu.Lock()
	other.mu.RLock()
	defer h.mu.Unlock()
	defer other.mu.RUnlock()

	for i := 0; i < hllRegs; i++ {
		ov := other.get(i)
		if ov > h.get(i) { h.set(i, ov) }
	}
	return estimate(h.regs)
}

// Serialize returns the HLL as a byte slice for persistence.
func (h *HLL) Serialize() []byte {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make([]byte, hllDenseLen)
	copy(out, h.regs)
	return out
}

// Deserialize restores an HLL from bytes.
func Deserialize(data []byte) *HLL {
	h := &HLL{regs: make([]byte, hllDenseLen)}
	copy(h.regs, data[:min(len(data), hllDenseLen)])
	return h
}

