// Package vector implements a Redis Vector Set-compatible data type with HNSW
// approximate nearest neighbour search, int8/BIN/FP32 quantization, and
// random-projection dimensionality reduction.
package vector

// DistanceMetric names the distance function used for similarity search.
type DistanceMetric string

const (
	MetricCosine    DistanceMetric = "cosine"
	MetricEuclidean DistanceMetric = "euclidean"
	MetricDot       DistanceMetric = "dot"
)

// QuantType names the quantization strategy.
type QuantType string

const (
	QuantFP32 QuantType = "fp32"
	QuantQ8   QuantType = "q8"
	QuantBin  QuantType = "bin"
)

// SearchResult is a single match from a similarity search.
type SearchResult struct {
	ID         string
	Score      float32
	Attributes []byte // JSON blob
}

// HNSWConfig holds tunable parameters for the HNSW index.
type HNSWConfig struct {
	M              int // max out-edges per node per layer (default 16, range 4-96)
	EfConstruction int // build-time exploration factor (default 200)
	EfDefault      int // default search-time exploration factor (default 100)
}

// DefaultHNSWConfig returns sensible HNSW defaults.
func DefaultHNSWConfig() HNSWConfig {
	return HNSWConfig{M: 16, EfConstruction: 200, EfDefault: 100}
}

// ReduceConfig holds dimensionality reduction settings.
type ReduceConfig struct {
	Enabled    bool
	TargetDim  int
	OrigDim    int
}

// VectorSetConfig is the full configuration for a VectorSet.
type VectorSetConfig struct {
	Metric  DistanceMetric
	Quant   QuantType
	HNSW    HNSWConfig
	Reduce  ReduceConfig
}

// DefaultVectorSetConfig returns sensible defaults.
func DefaultVectorSetConfig() VectorSetConfig {
	return VectorSetConfig{
		Metric: MetricCosine,
		Quant:  QuantQ8,
		HNSW:   DefaultHNSWConfig(),
	}
}

// VSimOptions controls a similarity search.
type VSimOptions struct {
	K         int      // number of results to return
	EF        int      // search exploration factor (0 = use default)
	WithScores bool
	Filter    string   // attribute filter expression (empty = no filter)
	FilterEF  int      // extra exploration during filtering (0 = auto)
	NoThread  bool     // disable multi-threading for this query
}

// VAddOptions controls vector insertion.
type VAddOptions struct {
	Quant    QuantType      // override default quantization
	EF       int            // override EF for insertion
	SetAttr  []byte         // JSON attributes to attach
	M        int            // override M for link count
	Reduce   *ReduceConfig  // reduce dimensions on insert
	NoQuant  bool           // equivalent to Quant: "fp32"
}

// VInfoResult holds metadata about a vector set.
type VInfoResult struct {
	Card      int
	Dim       int
	QuantType QuantType
	Metric    DistanceMetric
	HNSWM     int
	MaxLevel  int
	Reduced   bool
	OrigDim   int
}
