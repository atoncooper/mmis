package bitmap

import (
	"testing"
)

func TestSetBit(t *testing.T) {
	tests := []struct {
		name     string
		initial  []byte
		offset   int64
		bit      byte
		wantData []byte
		wantOld  int
	}{
		{"set first bit", []byte{0}, 0, 1, []byte{0x80}, 0},
		{"clear first bit", []byte{0x80}, 0, 0, []byte{0x00}, 1},
		{"set last bit", []byte{0}, 7, 1, []byte{0x01}, 0},
		{"set bit in second byte", []byte{0, 0}, 8, 1, []byte{0, 0x80}, 0},
		{"grow data for large offset", []byte{}, 100, 1, nil, 0},
		{"negative offset no-op", []byte{0}, -1, 1, []byte{0}, 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := append([]byte(nil), tt.initial...)
			if tt.name == "grow data for large offset" {
				data, _ = SetBit(data, tt.offset, tt.bit)
				if len(data) < 13 {
					t.Errorf("data not grown: len=%d", len(data))
				}
				return
			}
			got, old := SetBit(data, tt.offset, tt.bit)
			if old != tt.wantOld {
				t.Errorf("old bit = %d, want %d", old, tt.wantOld)
			}
			if len(got) != len(tt.wantData) {
				t.Errorf("len = %d, want %d", len(got), len(tt.wantData))
				return
			}
			for i := range got {
				if got[i] != tt.wantData[i] {
					t.Errorf("byte[%d] = %02x, want %02x", i, got[i], tt.wantData[i])
				}
			}
		})
	}
}

func TestGetBit(t *testing.T) {
	tests := []struct {
		name    string
		data    []byte
		offset  int64
		want    int
		wantErr bool
	}{
		{"get set bit", []byte{0x80}, 0, 1, false},
		{"get clear bit", []byte{0x7F}, 0, 0, false},
		{"get beyond data", []byte{0x80}, 8, 0, false},
		{"get last bit", []byte{0x01}, 7, 1, false},
		{"negative offset", []byte{0x80}, -1, 0, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := GetBit(tt.data, tt.offset)
			if (err != nil) != tt.wantErr {
				t.Errorf("err = %v, wantErr = %v", err, tt.wantErr)
				return
			}
			if err == nil && got != tt.want {
				t.Errorf("got = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestBitCount(t *testing.T) {
	data := []byte{0xFF, 0x0F, 0x00, 0xF0}
	tests := []struct {
		name  string
		start int64
		end   int64
		want  int64
	}{
		{"full range", 0, -1, 16},
		{"first byte", 0, 0, 8},
		{"second byte", 1, 1, 4},
		{"range with zeros", 0, 2, 12},
		{"negative start", -2, -1, 4},
		{"empty range", 0, 10, 16}, // end clamped
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := BitCount(data, tt.start, tt.end)
			if got != tt.want {
				t.Errorf("BitCount = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestBitPos(t *testing.T) {
	data := []byte{0x00, 0x04, 0xFF} // byte1: 00000100 (bit 13 set)
	tests := []struct {
		name  string
		bit   byte
		start int64
		end   int64
		want  int64
	}{
		{"find first 1", 1, 0, -1, 13},
		{"find first 0", 0, 0, -1, 0},
		{"find 1 in range", 1, 2, 2, 16},
		{"not found", 1, 0, 0, -1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := BitPos(data, tt.bit, tt.start, tt.end)
			if got != tt.want {
				t.Errorf("BitPos = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestBitOp(t *testing.T) {
	a := []byte{0xF0, 0x0F}
	b := []byte{0xFF, 0x00}
	c := []byte{0xAA, 0x55}

	tests := []struct {
		name    string
		op      string
		sources [][]byte
		want    []byte
	}{
		{"AND", "AND", [][]byte{a, b}, []byte{0xF0, 0x00}},
		{"OR", "OR", [][]byte{a, b}, []byte{0xFF, 0x0F}},
		{"XOR", "XOR", [][]byte{a, b}, []byte{0x0F, 0x0F}},
		{"NOT", "NOT", [][]byte{a}, []byte{0x0F, 0xF0}},
		{"AND three", "AND", [][]byte{a, b, c}, []byte{0xA0, 0x00}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := BitOp(tt.op, tt.sources...)
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("len = %d, want %d", len(got), len(tt.want))
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Errorf("byte[%d] = %02x, want %02x", i, got[i], tt.want[i])
				}
			}
		})
	}
}

func TestBitField_GetSetSigned(t *testing.T) {
	data := make([]byte, 4)

	ops := []BitFieldOp{
		{Op: 'S', Encoding: "i8", Offset: 0, Value: -1},
		{Op: 'G', Encoding: "i8", Offset: 0},
	}
	got, results, err := BitField(data, ops)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0] != -1 {
		t.Errorf("GET result = %v, want [-1]", results)
	}
	// Verify the set value
	val := getSigned(got, 0, 8, true)
	if val != -1 {
		t.Errorf("stored value = %d, want -1", val)
	}
}

func TestBitField_GetSetUnsigned(t *testing.T) {
	data := make([]byte, 4)

	ops := []BitFieldOp{
		{Op: 'S', Encoding: "u8", Offset: 0, Value: 255},
		{Op: 'G', Encoding: "u8", Offset: 0},
	}
	_, results, err := BitField(data, ops)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0] != 255 {
		t.Errorf("GET result = %v, want [255]", results)
	}
}

func TestBitField_IncrBy(t *testing.T) {
	data := make([]byte, 4)

	ops := []BitFieldOp{
		{Op: 'S', Encoding: "i16", Offset: 0, Value: 100},
		{Op: 'I', Encoding: "i16", Offset: 0, Value: 50},
		{Op: 'G', Encoding: "i16", Offset: 0},
	}
	_, results, err := BitField(data, ops)
	if err != nil {
		t.Fatal(err)
	}
	// INCRBY returns old value, GET returns current
	if len(results) != 2 || results[0] != 100 || results[1] != 150 {
		t.Errorf("results = %v, want [100, 150]", results)
	}
}

func TestBitField_OverflowWrap(t *testing.T) {
	data := make([]byte, 2)

	ops := []BitFieldOp{
		{Op: 'O', Overflow: OverflowWrap}, // overflow directive
		{Op: 'S', Encoding: "i8", Offset: 0, Value: 127},
		{Op: 'I', Encoding: "i8", Offset: 0, Value: 1},   // wraps to -128
		{Op: 'G', Encoding: "i8", Offset: 0},
	}
	_, results, err := BitField(data, ops)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 || results[0] != 127 || results[1] != -128 {
		t.Errorf("results = %v, want [127, -128]", results)
	}
}

func TestBitField_OverflowSat(t *testing.T) {
	data := make([]byte, 2)

	ops := []BitFieldOp{
		{Op: 'O', Overflow: OverflowSat},
		{Op: 'S', Encoding: "u8", Offset: 0, Value: 250},
		{Op: 'I', Encoding: "u8", Offset: 0, Value: 10}, // saturates at 255
		{Op: 'G', Encoding: "u8", Offset: 0},
	}
	_, results, err := BitField(data, ops)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 || results[0] != 250 || results[1] != 255 {
		t.Errorf("results = %v, want [250, 255]", results)
	}
}

func TestBitField_OverflowFail(t *testing.T) {
	data := make([]byte, 2)

	ops := []BitFieldOp{
		{Op: 'O', Overflow: OverflowFail},
		{Op: 'S', Encoding: "i8", Offset: 0, Value: 100},
		{Op: 'I', Encoding: "i8", Offset: 0, Value: 50}, // overflow would happen
	}
	_, _, err := BitField(data, ops)
	if err == nil {
		t.Error("expected overflow error")
	}
}

func TestPopCountTable(t *testing.T) {
	if popCount[0] != 0 {
		t.Error("popCount[0] should be 0")
	}
	if popCount[255] != 8 {
		t.Error("popCount[255] should be 8")
	}
	if popCount[0x0F] != 4 {
		t.Error("popCount[0x0F] should be 4")
	}
}
