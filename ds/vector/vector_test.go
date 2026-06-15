package vector

import (
	"fmt"
	"math/rand"
	"testing"
)

func TestHNSWInsertSearch(t *testing.T) {
	cfg := DefaultVectorSetConfig()
	cfg.HNSW.M = 8
	cfg.HNSW.EfConstruction = 100
	cfg.HNSW.EfDefault = 50

	vs := New(128, cfg)
	if vs.Card() != 0 {
		t.Fatal("expected empty set")
	}

	// Insert 1000 random vectors.
	ids := make([]string, 1000)
	rng := rand.New(rand.NewSource(42))
	for i := range 1000 {
		vec := randomVec(128, rng)
		id := fmt.Sprintf("id_%d", i)
		ids[i] = id
		if err := vs.Add(id, vec, VAddOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	if vs.Card() != 1000 {
		t.Fatalf("card = %d, want 1000", vs.Card())
	}

	// Search for nearest neighbours.
	query := randomVec(128, rng)
	results, err := vs.Sim(query, VSimOptions{K: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 10 {
		t.Fatalf("got %d results, want 10", len(results))
	}
	for _, r := range results {
		if r.ID == "" {
			t.Fatal("empty result ID")
		}
	}
}

func TestHNSWDelete(t *testing.T) {
	vs := New(16, DefaultVectorSetConfig())
	rng := rand.New(rand.NewSource(1))

	for i := range 100 {
		vs.Add(fmt.Sprintf("id_%d", i), randomVec(16, rng), VAddOptions{})
	}
	if vs.Card() != 100 {
		t.Fatalf("card = %d after insert", vs.Card())
	}

	vs.Remove("id_0", "id_1", "id_2")
	if vs.Card() != 97 {
		t.Fatalf("card = %d after delete, want 97", vs.Card())
	}
}

func TestQuantizeRoundTrip(t *testing.T) {
	vecs := [][]float32{
		{0.5, -0.3, 0.8, -0.1},
		{1.0, 0.0, -1.0, 0.5},
		{0.0, 0.0, 0.0, 0.0},
	}

	for _, qt := range []QuantType{QuantFP32, QuantQ8, QuantBin} {
		q := NewQuantizer(qt)
		for _, orig := range vecs {
			encoded := q.Encode(orig)
			decoded := q.Decode(encoded)
			if len(decoded) != len(orig) {
				t.Fatalf("%s: dim mismatch: got %d, want %d", qt, len(decoded), len(orig))
			}
			if qt == QuantFP32 {
				for i, v := range orig {
					if v != decoded[i] {
						t.Fatalf("%s: value mismatch at %d", qt, i)
					}
				}
			}
		}
	}
}

func TestFilterExpr(t *testing.T) {
	tests := []struct {
		expr   string
		attrs  string
		expect bool
	}{
		{".year >= 1990", `{"year":1995}`, true},
		{".year >= 1990", `{"year":1980}`, false},
		{".genre == \"action\"", `{"genre":"action"}`, true},
		{".genre == \"comedy\"", `{"genre":"action"}`, false},
		{".year >= 1990 && .genre == \"action\"", `{"year":1995,"genre":"action"}`, true},
		{".year >= 1990 && .genre == \"action\"", `{"year":1995,"genre":"comedy"}`, false},
		{".year >= 1990 || .genre == \"action\"", `{"year":1980,"genre":"action"}`, true},
		{".rating > 8.0", `{"rating":8.5}`, true},
	}

	for _, tt := range tests {
		f := ParseFilter(tt.expr)
		got := f.Evaluate([]byte(tt.attrs))
		if got != tt.expect {
			t.Errorf("filter %q on %s: got %v, want %v", tt.expr, tt.attrs, got, tt.expect)
		}
	}
}

func TestReduce(t *testing.T) {
	pm := NewProjectionMatrix(128, 32, 42)
	if pm == nil {
		t.Fatal("expected non-nil projection matrix")
	}
	vec := make([]float32, 128)
	for i := range vec {
		vec[i] = rand.Float32()
	}
	reduced := pm.Reduce(vec)
	if len(reduced) != 32 {
		t.Fatalf("reduced dim = %d, want 32", len(reduced))
	}
}

func TestInfo(t *testing.T) {
	vs := New(64, DefaultVectorSetConfig())
	info := vs.Info()
	if info.Dim != 64 {
		t.Fatalf("dim = %d, want 64", info.Dim)
	}
	if info.Card != 0 {
		t.Fatalf("card = %d, want 0", info.Card)
	}
	if info.QuantType != QuantQ8 {
		t.Fatalf("quant = %s, want q8", info.QuantType)
	}
}

func randomVec(dim int, rng *rand.Rand) []float32 {
	v := make([]float32, dim)
	for i := range v {
		v[i] = rng.Float32()*2 - 1
	}
	return v
}
