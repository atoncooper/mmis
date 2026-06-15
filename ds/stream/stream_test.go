package stream

import (
	"testing"
	"time"
)

func TestStreamIDParse(t *testing.T) {
	tests := []struct {
		input string
		ms    uint64
		seq   uint64
	}{
		{"*", 0, 0},
		{"0-0", 0, 0},
		{"1234567890-0", 1234567890, 0},
		{"1234567890-5", 1234567890, 5},
	}
	for _, tt := range tests {
		id, err := ParseStreamID(tt.input)
		if err != nil {
			t.Errorf("%s: %v", tt.input, err)
			continue
		}
		if id.Ms != tt.ms || id.Sequence != tt.seq {
			t.Errorf("%s: got %d-%d, want %d-%d", tt.input, id.Ms, id.Sequence, tt.ms, tt.seq)
		}
	}
}

func TestStreamIDCompare(t *testing.T) {
	a := StreamID{Ms: 100, Sequence: 5}
	b := StreamID{Ms: 100, Sequence: 10}
	c := StreamID{Ms: 200, Sequence: 0}
	if !a.Before(b) {
		t.Error("a should be before b")
	}
	if !b.Before(c) {
		t.Error("b should be before c")
	}
	if !a.Before(c) {
		t.Error("a should be before c")
	}
}

func TestXAdd(t *testing.T) {
	s := New()
	id, err := s.XAdd(ZeroID, false, 0, map[string]string{"name": "alice"})
	if err != nil {
		t.Fatal(err)
	}
	if id.Ms == 0 {
		t.Error("auto-generated ID should have non-zero ms")
	}
	if s.XLen() != 1 {
		t.Errorf("len = %d, want 1", s.XLen())
	}
}

func TestXAddWithMaxlen(t *testing.T) {
	s := New()
	for i := 0; i < 10; i++ {
		s.XAdd(ZeroID, false, 5, map[string]string{"i": "v"})
	}
	if s.XLen() != 5 {
		t.Errorf("len = %d, want 5", s.XLen())
	}
}

func TestXRead(t *testing.T) {
	s := New()
	id1, _ := s.XAdd(ZeroID, false, 0, map[string]string{"f": "1"})
	id2, _ := s.XAdd(ZeroID, false, 0, map[string]string{"f": "2"})
	_ = id1
	entries := s.XRead(id1, 10)
	if len(entries) != 1 {
		t.Fatalf("got %d entries, want 1", len(entries))
	}
	if entries[0].ID != id2 {
		t.Errorf("entry ID = %v, want %v", entries[0].ID, id2)
	}
}

func TestXRange(t *testing.T) {
	s := New()
	s.XAdd(ZeroID, false, 0, map[string]string{"f": "1"})
	s.XAdd(ZeroID, false, 0, map[string]string{"f": "2"})
	s.XAdd(ZeroID, false, 0, map[string]string{"f": "3"})

	entries := s.XRange(ZeroID, StreamID{Ms: ^uint64(0), Sequence: ^uint64(0)}, 0)
	if len(entries) != 3 {
		t.Errorf("XRange len = %d, want 3", len(entries))
	}

	entries = s.XRange(ZeroID, StreamID{Ms: ^uint64(0), Sequence: ^uint64(0)}, 2)
	if len(entries) != 2 {
		t.Errorf("XRange with count len = %d, want 2", len(entries))
	}
}

func TestXRevRange(t *testing.T) {
	s := New()
	s.XAdd(ZeroID, false, 0, map[string]string{"f": "1"})
	s.XAdd(ZeroID, false, 0, map[string]string{"f": "2"})

	entries := s.XRevRange(StreamID{Ms: ^uint64(0), Sequence: ^uint64(0)}, ZeroID, 0)
	if len(entries) != 2 {
		t.Errorf("XRevRange len = %d, want 2", len(entries))
	}
	if entries[0].Fields["f"] != "2" {
		t.Error("first entry should be the newest")
	}
}

func TestConsumerGroup(t *testing.T) {
	s := New()
	s.XAdd(ZeroID, false, 0, map[string]string{"f": "1"})
	s.XAdd(ZeroID, false, 0, map[string]string{"f": "2"})

	if err := s.XGroupCreate("g1", ZeroID); err != nil {
		t.Fatal(err)
	}
	if err := s.XGroupCreate("g1", ZeroID); err == nil {
		t.Error("duplicate group should fail")
	}

	entries, err := s.XReadGroup("g1", "c1", 10, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Errorf("XReadGroup len = %d, want 2", len(entries))
	}

	acked := s.XAck("g1", entries[0].ID)
	if acked != 1 {
		t.Errorf("XAck = %d, want 1", acked)
	}

	pending := s.XPending("g1", ZeroID, StreamID{Ms: ^uint64(0), Sequence: ^uint64(0)}, 0, "")
	if len(pending) != 1 {
		t.Errorf("XPending len = %d, want 1", len(pending))
	}
}

func TestXGroupDestroy(t *testing.T) {
	s := New()
	s.XGroupCreate("g1", ZeroID)
	if !s.XGroupDestroy("g1") {
		t.Error("XGroupDestroy should return true")
	}
	if s.XGroupDestroy("g1") {
		t.Error("XGroupDestroy on missing group should return false")
	}
}

func TestXGroupSetID(t *testing.T) {
	s := New()
	s.XGroupCreate("g1", ZeroID)
	newID := StreamID{Ms: 100, Sequence: 0}
	if err := s.XGroupSetID("g1", newID); err != nil {
		t.Fatal(err)
	}
	info := s.XInfoGroups()
	if info[0].LastDeliveredID != newID {
		t.Errorf("LastDeliveredID = %v, want %v", info[0].LastDeliveredID, newID)
	}
}

func TestXClaim(t *testing.T) {
	s := New()
	id1, _ := s.XAdd(ZeroID, false, 0, map[string]string{"f": "1"})

	s.XGroupCreate("g1", ZeroID)
	entries, _ := s.XReadGroup("g1", "c1", 10, false)
	_ = entries

	// Claim immediately — should not work (min idle not passed)
	claimed, err := s.XClaim("g1", "c2", time.Second, id1)
	if err != nil {
		t.Fatal(err)
	}
	if len(claimed) != 0 {
		t.Error("should not claim before min idle")
	}
}

func TestXDel(t *testing.T) {
	s := New()
	id1, _ := s.XAdd(ZeroID, false, 0, map[string]string{"f": "1"})
	id2, _ := s.XAdd(ZeroID, false, 0, map[string]string{"f": "2"})

	removed := s.XDel(id1)
	if removed != 1 {
		t.Errorf("XDel removed = %d, want 1", removed)
	}
	if s.XLen() != 1 {
		t.Errorf("len = %d, want 1", s.XLen())
	}
	_ = id2
}

func TestXTrim(t *testing.T) {
	s := New()
	for i := 0; i < 10; i++ {
		s.XAdd(ZeroID, false, 0, map[string]string{"i": "v"})
	}
	removed := s.XTrim(3)
	if removed != 7 {
		t.Errorf("XTrim removed = %d, want 7", removed)
	}
	if s.XLen() != 3 {
		t.Errorf("len = %d, want 3", s.XLen())
	}
}

func TestXInfo(t *testing.T) {
	s := New()
	s.XAdd(ZeroID, false, 0, map[string]string{"f": "1"})
	s.XGroupCreate("g1", ZeroID)

	info := s.XInfoStream()
	if info.Length != 1 {
		t.Errorf("length = %d, want 1", info.Length)
	}
	if info.Groups != 1 {
		t.Errorf("groups = %d, want 1", info.Groups)
	}
}

func TestNoGroupError(t *testing.T) {
	s := New()
	_, err := s.XReadGroup("nonexistent", "c1", 10, false)
	if err == nil {
		t.Error("expected NOGROUP error")
	}
}

func TestErrantConsumerCleanup(t *testing.T) {
	s := New()
	s.XAdd(ZeroID, false, 0, map[string]string{"f": "1"})
	s.XGroupCreate("g1", ZeroID)
	entries, _ := s.XReadGroup("g1", "c1", 10, false)

	pending, err := s.XGroupDelConsumer("g1", "c1")
	if err != nil {
		t.Fatal(err)
	}
	if pending != 1 {
		t.Errorf("pending = %d, want 1", pending)
	}
	_ = entries
}
