package vector

import (
	"encoding/binary"
	"math"
)

// Quantizer encodes and decodes vectors for storage.
type Quantizer interface {
	Encode(vec []float32) []byte
	Decode(data []byte) []float32
	BytesPerVector(dim int) int
	Name() QuantType
}

// NewQuantizer returns a quantizer for the given type and dimension.
func NewQuantizer(qt QuantType) Quantizer {
	switch qt {
	case QuantBin:
		return &binQuantizer{}
	case QuantQ8:
		return &int8Quantizer{}
	default:
		return &fp32Quantizer{}
	}
}

// fp32Quantizer stores vectors as raw float32.
type fp32Quantizer struct{}

func (q *fp32Quantizer) Name() QuantType            { return QuantFP32 }
func (q *fp32Quantizer) BytesPerVector(dim int) int  { return dim * 4 }

func (q *fp32Quantizer) Encode(vec []float32) []byte {
	buf := make([]byte, len(vec)*4)
	for i, v := range vec {
		binary.BigEndian.PutUint32(buf[i*4:], math.Float32bits(v))
	}
	return buf
}

func (q *fp32Quantizer) Decode(data []byte) []float32 {
	n := len(data) / 4
	vec := make([]float32, n)
	for i := range n {
		vec[i] = math.Float32frombits(binary.BigEndian.Uint32(data[i*4:]))
	}
	return vec
}

// int8Quantizer uses per-vector linear quantization to int8.
// Format: [scale:4B][q0:1B][q1:1B]...[qN:1B]
type int8Quantizer struct{}

func (q *int8Quantizer) Name() QuantType            { return QuantQ8 }
func (q *int8Quantizer) BytesPerVector(dim int) int  { return 4 + dim }

func (q *int8Quantizer) Encode(vec []float32) []byte {
	// Find max absolute value.
	maxAbs := float32(0)
	for _, v := range vec {
		a := float32(math.Abs(float64(v)))
		if a > maxAbs {
			maxAbs = a
		}
	}
	if maxAbs == 0 {
		maxAbs = 1
	}
	scale := maxAbs / 127.0
	invScale := 1.0 / scale

	buf := make([]byte, 4+len(vec))
	binary.BigEndian.PutUint32(buf[0:4], math.Float32bits(scale))
	for i, v := range vec {
		qv := int32(math.Round(float64(v * invScale)))
		if qv > 127 {
			qv = 127
		} else if qv < -127 {
			qv = -127
		}
		buf[4+i] = byte(int8(qv))
	}
	return buf
}

func (q *int8Quantizer) Decode(data []byte) []float32 {
	if len(data) < 4 {
		return nil
	}
	scale := math.Float32frombits(binary.BigEndian.Uint32(data[0:4]))
	n := len(data) - 4
	vec := make([]float32, n)
	for i := range n {
		vec[i] = float32(int8(data[4+i])) * scale
	}
	return vec
}

// binQuantizer uses binary quantization (one bit per dimension).
// Format: [dim:2B][bit-packed data]
type binQuantizer struct{}

func (q *binQuantizer) Name() QuantType            { return QuantBin }
func (q *binQuantizer) BytesPerVector(dim int) int  { return 2 + (dim + 7) / 8 }

func (q *binQuantizer) Encode(vec []float32) []byte {
	n := (len(vec) + 7) / 8
	buf := make([]byte, 2+n)
	btu16(buf[0:2], uint16(len(vec)))
	for i, v := range vec {
		if v > 0 {
			buf[2+i/8] |= 1 << (7 - uint(i%8))
		}
	}
	return buf
}

func (q *binQuantizer) Decode(data []byte) []float32 {
	if len(data) < 2 {
		return nil
	}
	dim := int(bu16(data[0:2]))
	vec := make([]float32, dim)
	for i := range dim {
		if data[2+i/8]&(1<<(7-uint(i%8))) != 0 {
			vec[i] = 1.0
		} else {
			vec[i] = -1.0
		}
	}
	return vec
}

func btu16(b []byte, v uint16) {
	b[0] = byte(v >> 8)
	b[1] = byte(v)
}

func bu16(b []byte) uint16 {
	return uint16(b[0])<<8 | uint16(b[1])
}

// --- Distance functions operating on quantized data ---

// CosineDistance computes cosine distance between two float32 vectors.
func CosineDistance(a, b []float32) float32 {
	var dot, normA, normB float32
	for i := range a {
		dot += a[i] * b[i]
		normA += a[i] * a[i]
		normB += b[i] * b[i]
	}
	if normA == 0 || normB == 0 {
		return 1.0
	}
	return 1.0 - dot/float32(math.Sqrt(float64(normA)*float64(normB)))
}

// EuclideanDistance computes squared Euclidean distance.
func EuclideanDistance(a, b []float32) float32 {
	var sum float32
	for i := range a {
		d := a[i] - b[i]
		sum += d * d
	}
	return sum
}

// DotProductSimilarity computes negative dot product (lower = more similar).
func DotProductSimilarity(a, b []float32) float32 {
	var dot float32
	for i := range a {
		dot += a[i] * b[i]
	}
	return -dot
}

// DistanceFunc returns the appropriate distance function for a metric.
func DistanceFunc(metric DistanceMetric) func(a, b []float32) float32 {
	switch metric {
	case MetricEuclidean:
		return EuclideanDistance
	case MetricDot:
		return DotProductSimilarity
	default:
		return CosineDistance
	}
}
