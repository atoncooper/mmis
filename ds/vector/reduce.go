package vector

import (
	"math"
	"math/rand"
)

// ProjectionMatrix is a random projection matrix for dimensionality reduction.
type ProjectionMatrix struct {
	OrigDim   int
	TargetDim int
	Seed      int64
	matrix    []float32 // targetDim × origDim, row-major
}

// NewProjectionMatrix creates a random projection matrix using a seeded RNG.
// Uses the Johnson-Lindenstrauss lemma: each entry is drawn from N(0, 1/d).
func NewProjectionMatrix(origDim, targetDim int, seed int64) *ProjectionMatrix {
	if targetDim >= origDim {
		return nil
	}
	rng := rand.New(rand.NewSource(seed))
	n := targetDim * origDim
	matrix := make([]float32, n)
	invD := 1.0 / float32(origDim)
	for i := range n {
		// Approximate N(0, 1/d) using Box-Muller with scaled variance
		u1 := rng.Float32()
		u2 := rng.Float32()
		if u1 < 1e-8 {
			u1 = 1e-8
		}
		matrix[i] = float32(math.Sqrt(-2.0*math.Log(float64(u1)))*math.Cos(2.0*math.Pi*float64(u2))) * float32(math.Sqrt(float64(invD)))
	}
	return &ProjectionMatrix{
		OrigDim:   origDim,
		TargetDim: targetDim,
		Seed:      seed,
		matrix:    matrix,
	}
}

// Reduce projects a high-dimensional vector to the target dimension.
func (pm *ProjectionMatrix) Reduce(vec []float32) []float32 {
	if len(vec) != pm.OrigDim {
		return nil
	}
	result := make([]float32, pm.TargetDim)
	for i := 0; i < pm.TargetDim; i++ {
		row := pm.matrix[i*pm.OrigDim : (i+1)*pm.OrigDim]
		var dot float32
		for j, v := range vec {
			dot += row[j] * v
		}
		result[i] = dot
	}
	return result
}

// ReduceBatch projects multiple vectors.
func (pm *ProjectionMatrix) ReduceBatch(vecs [][]float32) [][]float32 {
	out := make([][]float32, len(vecs))
	for i, v := range vecs {
		out[i] = pm.Reduce(v)
	}
	return out
}

// normalize L2-normalizes a vector in place.
func normalize(v []float32) {
	var sum float32
	for _, x := range v {
		sum += x * x
	}
	norm := float32(math.Sqrt(float64(sum)))
	if norm < 1e-12 {
		return
	}
	inv := 1.0 / norm
	for i := range v {
		v[i] *= inv
	}
}
