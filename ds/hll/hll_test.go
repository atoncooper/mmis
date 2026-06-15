package hll

import (
	"fmt"
	"testing"
)

func TestAddCount(t *testing.T) {
	h := New()
	r := make([]byte, 4)
	for i := 0; i < 10000; i++ {
		r[0] = byte(i); r[1] = byte(i >> 8); r[2] = byte(i >> 16)
		h.Add(r)
	}
	c := h.Count()
	if c < 9000 || c > 11000 {
		t.Errorf("expected ~10000, got %d (error=%.1f%%)", c, float64(c-10000)/100)
	}
}

func TestMerge(t *testing.T) {
	a := New()
	b := New()
	r := make([]byte, 8)
	for i := 0; i < 5000; i++ {
		r[0] = byte(i); r[1] = byte(i >> 8); r[2] = 'a'
		a.Add(r)
	}
	for i := 3000; i < 8000; i++ {
		r[0] = byte(i); r[1] = byte(i >> 8); r[2] = 'b'
		b.Add(r)
	}
	c := a.Merge(b)
	if c < 8500 || c > 11500 {
		t.Errorf("expected ~10000, got %d", c)
	}
}

func TestSerialize(t *testing.T) {
	h := New()
	for i := 0; i < 1000; i++ {
		h.AddString(fmt.Sprintf("s-%d", i))
	}
	data := h.Serialize()
	restored := Deserialize(data)
	if restored.Count() != h.Count() {
		t.Errorf("count mismatch: %d vs %d", h.Count(), restored.Count())
	}
}

func TestEmpty(t *testing.T) {
	h := New()
	if h.Count() != 0 {
		t.Errorf("empty HLL should have count 0, got %d", h.Count())
	}
}
