package mmis

import (
	"testing"
)

// --- FeatureMatrix ---

func TestFeatureMatrix_PushGetRecent(t *testing.T) {
	m := NewFeatureMatrix(10)
	for i := 0; i < 5; i++ {
		m.Push(WindowStats{MemUsageRatio: float64(i) / 10})
	}
	recent := m.GetRecent(3)
	if len(recent) != 3 {
		t.Fatalf("expected 3, got %d", len(recent))
	}
	if recent[0].MemUsageRatio != 0.2 {
		t.Errorf("idx 0: expected 0.2, got %f", recent[0].MemUsageRatio)
	}
	if recent[2].MemUsageRatio != 0.4 {
		t.Errorf("idx 2: expected 0.4, got %f", recent[2].MemUsageRatio)
	}
	if m.Len() != 5 {
		t.Errorf("expected 5, got %d", m.Len())
	}
}

func TestFeatureMatrix_WrapAround(t *testing.T) {
	m := NewFeatureMatrix(4)
	for i := 0; i < 6; i++ {
		m.Push(WindowStats{MemUsageRatio: float64(i) / 10})
	}
	if m.Len() != 4 {
		t.Errorf("expected 4, got %d", m.Len())
	}
	last, ok := m.Last()
	if !ok || last.MemUsageRatio != 0.5 {
		t.Errorf("expected 0.5, got %f", last.MemUsageRatio)
	}
}

func TestFeatureMatrix_Last(t *testing.T) {
	m := NewFeatureMatrix(10)
	if _, ok := m.Last(); ok {
		t.Error("expected !ok from empty matrix")
	}
	m.Push(WindowStats{MemUsageRatio: 0.3})
	last, ok := m.Last()
	if !ok || last.MemUsageRatio != 0.3 {
		t.Error("expected 0.3")
	}
}

func TestFeatureMatrix_Concurrency(t *testing.T) {
	m := NewFeatureMatrix(100)
	done := make(chan struct{})
	for i := 0; i < 4; i++ {
		go func() {
			for j := 0; j < 100; j++ {
				m.Push(WindowStats{})
			}
			done <- struct{}{}
		}()
	}
	for i := 0; i < 4; i++ {
		<-done
	}
	if m.Len() > 100 {
		t.Errorf("capacity exceeded: %d", m.Len())
	}
}

// --- PID ---

func TestPID_Compute(t *testing.T) {
	pid := NewPIDController(PIDConfig{Kp: 1.0, Ki: 0, Kd: 0, Setpoint: 0.6, Min: -1, Max: 1})
	out := pid.Compute(0.5, 1.0) // measured=0.5, setpoint=0.6 → error=0.1 → P=0.1
	if out < 0.09 || out > 0.11 {
		t.Errorf("expected ~0.1, got %f", out)
	}
}

func TestPID_Clamping(t *testing.T) {
	pid := NewPIDController(PIDConfig{Kp: 2.0, Ki: 0, Kd: 0, Setpoint: 0.6, Min: -0.5, Max: 0.5})
	out := pid.Compute(0.1, 1.0) // error=0.5 → P=1.0 → clamped to 0.5
	if out != 0.5 {
		t.Errorf("expected 0.5 (clamped), got %f", out)
	}
}

// --- Scoring functions ---

func TestComputeScore_Idle(t *testing.T) {
	stats := WindowStats{
		HitRate:          0.95,
		EvictionsPerSec:  5,
		KeysGrowthRate:   50,
		MemGrowthRate:    0,
		MemUsageRatio:    0.3,
	}
	w := DefaultWeights()
	s := computeScore(stats, w)
	if s > 0.1 {
		t.Errorf("idle system should be near 0, got %f", s)
	}
}

func TestComputeScore_HighPressure(t *testing.T) {
	stats := WindowStats{
		HitRate:          0.55,
		EvictionsPerSec:  120,
		KeysGrowthRate:   800,
		MemGrowthRate:    0.06,
		MemUsageRatio:    0.90,
		PIDSetpointDeviation: 0.8,
		MRCMissRatio:     0.4,
		MRCMissRatioTrend: 0.1,
	}
	w := DefaultWeights()
	s := computeScore(stats, w)
	if s < 0.5 {
		t.Errorf("high-pressure system should be above 0.5, got %f", s)
	}
}

func TestComputeScore_WeightsSumToDecision(t *testing.T) {
	w := DefaultWeights()
	sum := w.EvictionPressure + w.HitRate + w.MemGrowth +
		w.KeysGrowth + w.PIDDeviation + w.MRCMissRatio + w.MRCTrend
	if sum < 0.99 || sum > 1.01 {
		t.Errorf("weights should sum to ~1.0, got %f", sum)
	}
}

func TestComputeScore_AllZero(t *testing.T) {
	// All-zero stats have HitRate=0 which means terrible cache (score > 0).
	// Use stats that represent a perfectly healthy idle system.
	stats := WindowStats{
		HitRate:         0.96,
		EvictionsPerSec: 0,
		KeysGrowthRate:  0,
		MemGrowthRate:   0,
		MemUsageRatio:   0.3,
	}
	s := computeScore(stats, DefaultWeights())
	if s > 0.1 {
		t.Errorf("healthy idle system should be near 0, got %f", s)
	}
}

// --- Decide (new two-phase logic) ---

func TestDecide_EvictWhenNoPressure(t *testing.T) {
	matrix := NewFeatureMatrix(10)
	stats := WindowStats{
		MemUsageRatio:  0.2,
		HitRate:        0.95,
		EvictionsPerSec: 3,    // below threshold
		KeysGrowthRate:  100,  // below threshold
	}
	d, _ := Decide(stats, matrix, DefaultWeights(), DefaultDecisionConfig())
	if d != DecisionEvict {
		t.Errorf("expected EVICT (no pressure), got %s", d)
	}
}

func TestDecide_MigrateWhenPressureAndRoom(t *testing.T) {
	matrix := NewFeatureMatrix(10)
	// Fill with high-pressure windows
	for i := 0; i < 5; i++ {
		matrix.Push(WindowStats{
			MemUsageRatio:   0.5,
			HitRate:         0.3,  // low → LRU struggling
			EvictionsPerSec: 150,  // high pressure
			KeysGrowthRate:  600,  // high growth
		})
	}
	stats := WindowStats{
		MemUsageRatio:   0.5,  // below memHeadroom (0.8)
		HitRate:         0.3,  // below hitRateGate (0.6)
		EvictionsPerSec: 150,
		KeysGrowthRate:  600,
	}
	d, _ := Decide(stats, matrix, DefaultWeights(), DefaultDecisionConfig())
	if d != DecisionMigrate {
		t.Errorf("expected MIGRATE (pressure + room + LRU failing), got %s", d)
	}
}

func TestDecide_EvictWhenHitRateHigh(t *testing.T) {
	// High hit rate but no pressure: eviction rate is low, keys growth is low.
	matrix := NewFeatureMatrix(10)
	for i := 0; i < 5; i++ {
		matrix.Push(WindowStats{
			MemUsageRatio:  0.5,
			HitRate:        0.85,
			EvictionsPerSec: 5,   // below threshold
			KeysGrowthRate:  100, // below threshold
		})
	}
	stats := WindowStats{
		MemUsageRatio:  0.5,
		HitRate:        0.85,
		EvictionsPerSec: 5,
		KeysGrowthRate:  100,
	}
	d, _ := Decide(stats, matrix, DefaultWeights(), DefaultDecisionConfig())
	if d != DecisionEvict {
		t.Errorf("expected EVICT (no pressure + high hit rate), got %s", d)
	}
}

func TestDecide_EvictWhenMemoryTight(t *testing.T) {
	matrix := NewFeatureMatrix(10)
	for i := 0; i < 5; i++ {
		matrix.Push(WindowStats{
			MemUsageRatio:   0.9, // above memHeadroom
			HitRate:         0.3,
			EvictionsPerSec: 150,
		})
	}
	stats := WindowStats{
		MemUsageRatio:   0.9,  // memory tight
		HitRate:         0.3,
		EvictionsPerSec: 150,
	}
	d, _ := Decide(stats, matrix, DefaultWeights(), DefaultDecisionConfig())
	if d != DecisionEvict {
		t.Errorf("expected EVICT (memory tight), got %s", d)
	}
}

func TestDecide_EvictWhenRehashing(t *testing.T) {
	matrix := NewFeatureMatrix(10)
	for i := 0; i < 5; i++ {
		matrix.Push(WindowStats{
			MemUsageRatio:   0.5,
			HitRate:         0.3,
			EvictionsPerSec: 150,
		})
	}
	stats := WindowStats{
		MemUsageRatio:   0.5,
		HitRate:         0.3,
		EvictionsPerSec: 150,
		RehashActive:    true, // should suppress expansion
	}
	d, _ := Decide(stats, matrix, DefaultWeights(), DefaultDecisionConfig())
	if d != DecisionEvict {
		t.Errorf("expected EVICT (rehash active), got %s", d)
	}
}

func TestDecide_SingleWindowStrongPressure(t *testing.T) {
	// Not enough history, but pressure is very strong (>0.8)
	matrix := NewFeatureMatrix(10)
	matrix.Push(WindowStats{
		MemUsageRatio:   0.5,
		HitRate:         0.3,
		EvictionsPerSec: 20000,
		KeysGrowthRate:  20000,
		MemGrowthRate:   0.1,
	})
	stats := WindowStats{
		MemUsageRatio:   0.5,
		HitRate:         0.3,
		EvictionsPerSec: 20000,
		KeysGrowthRate:  20000,
		MemGrowthRate:   0.1,
	}
	d, _ := Decide(stats, matrix, DefaultWeights(), DefaultDecisionConfig())
	if d != DecisionMigrate {
		t.Errorf("expected MIGRATE (single window but very strong pressure), got %s", d)
	}
}

// --- Migrator ---

func TestNextPowerOfTwo(t *testing.T) {
	cases := []struct{ in, want int }{
		{1, 1}, {2, 2}, {3, 4}, {4, 4},
		{5, 8}, {8, 8}, {9, 16}, {15, 16},
		{16, 16}, {17, 32}, {100, 128}, {1000, 1024},
	}
	for _, c := range cases {
		got := nextPowerOfTwo(c.in)
		if got != c.want {
			t.Errorf("nextPowerOfTwo(%d) = %d, want %d", c.in, got, c.want)
		}
	}
}

func TestMigrator_CalculateTargetShards(t *testing.T) {
	e := &IncrementalMigrationExecutor{
		cfg: DefaultMigratorConfig(),
	}
	// 1024 keys / 512 per shard = 2 → nextPowerOfTwo = 2, MinShards clamps to 4
	s := e.calculateTargetShards(1024)
	if s != 4 {
		t.Errorf("expected 4, got %d", s)
	}
	// 4096 / 512 = 8 → 8
	s = e.calculateTargetShards(4096)
	if s != 8 {
		t.Errorf("expected 8, got %d", s)
	}
	// 100000 / 512 = 195 → nextPowerOfTwo = 256
	s = e.calculateTargetShards(100000)
	if s != 256 {
		t.Errorf("expected 256, got %d", s)
	}
}

func TestMigrator_ShouldPause(t *testing.T) {
	e := &IncrementalMigrationExecutor{
		cfg: MigratorConfig{
			PauseOnCPUThreshold: 0.80,
			PauseOnMemThreshold: 0.85,
		},
	}
	if e.shouldPause() {
		t.Error("should not pause when no monitor data")
	}
}

func TestDecisionEvent_Fields(t *testing.T) {
	event := DecisionEvent{
		Decision: DecisionMigrate,
		Score:    0.85,
	}
	if event.Decision != DecisionMigrate {
		t.Error("wrong decision")
	}
	if event.Score != 0.85 {
		t.Error("wrong score")
	}
}
