// Package bitmap implements Redis-compatible bitmap operations on byte slices.
// Operations are stateless — they accept []byte values directly.
package bitmap

import (
	"math/bits"
	"strconv"
	"strings"
)

// Overflow mode constants for BITFIELD.
const (
	OverflowWrap byte = iota
	OverflowSat
	OverflowFail
)

// BitFieldOp describes a single BITFIELD sub-command.
type BitFieldOp struct {
	Op       byte   // 'G', 'S', or 'I' (GET/SET/INCRBY)
	Encoding string // e.g. "u8", "i16"
	Offset   int64  // bit offset (may be prefixed with '#')
	Value    int64  // operand for SET/INCRBY
	Overflow byte   // WRAP (0), SAT (1), FAIL (2)
}

// SetBit sets or clears the bit at offset in data. Returns a new slice (grown if
// needed) and the previous bit value (0 or 1).
func SetBit(data []byte, offset int64, bit byte) ([]byte, int) {
	if offset < 0 {
		return data, 0
	}
	bytePos := offset >> 3
	if int(bytePos) >= len(data) {
		data = growToFit(data, offset)
	}
	mask := byte(1 << (7 - (offset & 7)))
	old := 0
	if data[bytePos]&mask != 0 {
		old = 1
	}
	if bit != 0 {
		data[bytePos] |= mask
	} else {
		data[bytePos] &^= mask
	}
	return data, old
}

// GetBit returns the bit value (0 or 1) at offset in data.
func GetBit(data []byte, offset int64) (int, error) {
	if offset < 0 {
		return 0, errNegativeOffset()
	}
	bytePos := offset >> 3
	if int(bytePos) >= len(data) {
		return 0, nil
	}
	if data[bytePos]&(1<<(7-(offset&7))) != 0 {
		return 1, nil
	}
	return 0, nil
}

// popCount is a precomputed table for fast byte-level bit counting.
var popCount = [256]byte{}

func init() {
	for i := 0; i < 256; i++ {
		popCount[i] = byte(bits.OnesCount8(uint8(i)))
	}
}

// BitCount counts the number of set bits in data[start:end] (byte indices, inclusive).
// Negative start/end count from the end.
func BitCount(data []byte, start, end int64) int64 {
	n := int64(len(data))
	start, end = normalizeBitRange(start, end, n)
	if start > end || start >= n {
		return 0
	}
	count := int64(0)
	for i := start; i <= end; i++ {
		count += int64(popCount[data[i]])
	}
	return count
}

// BitPos finds the first bit set to 'bit' (0 or 1) in data[start:end] (byte indices).
// Returns the absolute bit position, or -1 if not found.
func BitPos(data []byte, bit byte, start, end int64) int64 {
	n := int64(len(data))
	start, end = normalizeBitRange(start, end, n)
	if start > end || start >= n {
		return -1
	}
	for i := start; i <= end; i++ {
		b := data[i]
		for j := 7; j >= 0; j-- {
			val := byte(0)
			if b&(1<<j) != 0 {
				val = 1
			}
			if val == bit {
				return i*8 + (7 - int64(j))
			}
		}
	}
	return -1
}

// BitOp performs bitwise operations on source byte slices.
// Operations: "AND", "OR", "XOR", "NOT".
func BitOp(op string, sources ...[]byte) ([]byte, error) {
	switch strings.ToUpper(op) {
	case "NOT":
		if len(sources) != 1 {
			return nil, errBitOp("NOT requires exactly 1 source key")
		}
		out := make([]byte, len(sources[0]))
		for i, b := range sources[0] {
			out[i] = ^b
		}
		return out, nil
	case "AND", "OR", "XOR":
		if len(sources) < 1 {
			return nil, errBitOp(op + " requires at least 1 source key")
		}
		maxLen := 0
		for _, src := range sources {
			if len(src) > maxLen {
				maxLen = len(src)
			}
		}
		out := make([]byte, maxLen)
		if len(sources) > 0 {
			copy(out, sources[0])
		}
		for _, src := range sources[1:] {
			for i := 0; i < len(src); i++ {
				switch op {
				case "AND":
					out[i] &= src[i]
				case "OR":
					out[i] |= src[i]
				case "XOR":
					out[i] ^= src[i]
				}
			}
			// Bytes beyond src length: AND → 0, OR → unchanged, XOR → unchanged
			if op == "AND" {
				for i := len(src); i < maxLen; i++ {
					out[i] = 0
				}
			}
		}
		return out, nil
	default:
		return nil, errBitOp("unknown operation: " + op)
	}
}

// BitField executes a sequence of BITFIELD sub-commands on data.
// Returns the modified data and the results for each GET/INCRBY sub-command.
// SET sub-commands produce no result entry.
func BitField(data []byte, ops []BitFieldOp) ([]byte, []int64, error) {
	overflow := byte(OverflowWrap)
	var results []int64

	for _, op := range ops {
		switch op.Op {
		case 'G', 'S', 'I':
		default:
			// Overflow directive
			if op.Op == 'O' && op.Encoding == "" {
				overflow = op.Overflow
				continue
			}
			return data, results, errBitField("unknown sub-command: " + string(op.Op))
		}

		enc, err := parseEncoding(op.Encoding)
		if err != nil {
			return data, results, err
		}
		offset := resolveOffset(op.Offset, enc.bits, len(data))

		switch op.Op {
		case 'G':
			val := getSigned(data, offset, enc.bits, enc.signed)
			results = append(results, val)
		case 'S':
			data = setSigned(data, offset, enc.bits, enc.signed, op.Value, overflow)
		case 'I':
			old := getSigned(data, offset, enc.bits, enc.signed)
			newVal, appliedOverflow := applyOverflow(old, op.Value, enc.bits, enc.signed, overflow)
			if overflow == OverflowFail && appliedOverflow {
				results = append(results, 0) // nil on overflow failure
				return data, results, errBitField("overflow would occur")
			}
			data = setSigned(data, offset, enc.bits, enc.signed, newVal, overflow)
			results = append(results, old)
		}
	}
	return data, results, nil
}

type encoding struct {
	bits   int
	signed bool
}

func parseEncoding(s string) (encoding, error) {
	if len(s) < 2 {
		return encoding{}, errBitField("invalid encoding: " + s)
	}
	signed := false
	switch s[0] {
	case 'i':
		signed = true
	case 'u':
		signed = false
	default:
		return encoding{}, errBitField("invalid encoding type: " + s)
	}
	bits_, err := strconv.Atoi(s[1:])
	if err != nil || bits_ < 1 || bits_ > 64 {
		return encoding{}, errBitField("invalid bit width: " + s)
	}
	return encoding{bits: bits_, signed: signed}, nil
}

func resolveOffset(offset int64, _ int, dataLen int) int64 {
	// The protocol layer already resolves '#' multiplier.
	bytePos := offset
	if bytePos < 0 {
		bytePos = int64(dataLen) + bytePos
	}
	if bytePos < 0 {
		bytePos = 0
	}
	return bytePos * 8
}

func getSigned(data []byte, bitOffset int64, bits_ int, signed bool) int64 {
	// Read bits MSB-first (matching setSigned write order).
	var val uint64
	for i := 0; i < bits_; i++ {
		idx := int(bitOffset>>3) + (int(bitOffset&7)+i)/8
		bitPos := (int(bitOffset&7) + i) % 8
		if idx < len(data) && data[idx]&(1<<(7-bitPos)) != 0 {
			val |= 1 << (bits_ - 1 - i)
		}
	}
	if signed && (val>>(bits_-1))&1 != 0 {
		val |= ^uint64(0) << bits_
	}
	return int64(val)
}

func setSigned(data []byte, bitOffset int64, bits_ int, signed bool, value int64, _ byte) []byte {
	bytePos := int(bitOffset >> 3)
	bitShift := int(bitOffset & 7)

	// Grow data if needed
	needLen := bytePos + (bitShift+bits_+7)/8
	for len(data) < needLen {
		data = append(data, 0)
	}

	uval := uint64(value)
	if !signed && value < 0 {
		uval = 0
	}

	mask := uint64(1<<bits_ - 1)
	uval &= mask

	// Write bits
	for i := 0; i < bits_; i++ {
		idx := bytePos + (bitShift+i)/8
		shift := (bitShift + i) % 8
		if idx >= len(data) {
			data = append(data, 0)
		}
		if uval&(1<<(bits_-1-i)) != 0 {
			data[idx] |= 1 << (7 - shift)
		} else {
			data[idx] &^= 1 << (7 - shift)
		}
	}
	return data
}

func applyOverflow(old, delta int64, bits_ int, signed bool, mode byte) (int64, bool) {
	var min_, max_ int64
	if signed {
		max_ = int64(1<<(bits_-1) - 1)
		min_ = int64(-1 << (bits_ - 1))
	} else {
		max_ = int64(1<<bits_ - 1)
		min_ = 0
	}

	result := old + delta
	if result >= min_ && result <= max_ {
		return result, false
	}

	// Overflow detected
	switch mode {
	case OverflowWrap:
		if signed {
			range_ := uint64(1) << bits_
			wrapped := (uint64(result) - uint64(min_)) % range_
			return int64(wrapped) + min_, true
		}
		return result & max_, true
	case OverflowSat:
		if result > max_ {
			return max_, true
		}
		return min_, true
	case OverflowFail:
		return 0, true
	default:
		return result & max_, true
	}
}

func growToFit(data []byte, offset int64) []byte {
	needLen := int(offset>>3) + 1
	for len(data) < needLen {
		data = append(data, 0)
	}
	return data
}

func normalizeBitRange(start, end, n int64) (int64, int64) {
	if start < 0 {
		start = n + start
	}
	if end < 0 {
		end = n + end
	}
	if start < 0 {
		start = 0
	}
	if end >= n {
		end = n - 1
	}
	return start, end
}

func errNegativeOffset() error {
	return &bitmapError{"bit offset cannot be negative"}
}

func errBitOp(msg string) error {
	return &bitmapError{"BITOP: " + msg}
}

func errBitField(msg string) error {
	return &bitmapError{"BITFIELD: " + msg}
}

type bitmapError struct{ msg string }

func (e *bitmapError) Error() string { return e.msg }
