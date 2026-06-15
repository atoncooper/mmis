package mmis

// ScoreWeights controls the relative importance of each factor in the scorecard.
type ScoreWeights struct {
	EvictionPressure float64 // evictions/s impact
	HitRate          float64 // hit rate degradation impact
	MemGrowth        float64 // memory growth rate impact
	KeysGrowth       float64 // key growth rate impact
	PIDDeviation     float64 // PID setpoint deviation impact
	MRCMissRatio     float64 // MRC miss-ratio impact
	MRCTrend         float64 // MRC miss-ratio trend impact
}

// DefaultWeights returns production-tuned weights.
func DefaultWeights() ScoreWeights {
	return ScoreWeights{
		EvictionPressure: 0.18,
		HitRate:          0.20,
		MemGrowth:        0.15,
		KeysGrowth:       0.12,
		PIDDeviation:     0.15,
		MRCMissRatio:     0.12,
		MRCTrend:         0.08,
	}
}

// ── Decision thresholds ─────────────────────────────────────────────────────

const (
	evictionPressureThreshold = 10.0
	keysGrowthThreshold       = 500.0
	memHeadroom               = 0.80
	hitRateGate               = 0.60
	shrinkHitRateGate         = 0.80
	defaultCooldownWindows    = 12
	defaultQuietWindows       = 6
	pressureWindows           = 2
)

// DecisionConfig holds tunable parameters for the decision engine.
// The zero value is not valid; use DefaultDecisionConfig().
type DecisionConfig struct {
	CooldownWindows int // shrink cooldown windows (default 12 → 6 s @ 500 ms)
	QuietWindows    int // quiet confirmation windows (default 6 → 3 s @ 500 ms)
}

// DefaultDecisionConfig returns the production-tuned decision config.
func DefaultDecisionConfig() DecisionConfig {
	return DecisionConfig{
		CooldownWindows: defaultCooldownWindows,
		QuietWindows:    defaultQuietWindows,
	}
}

// Decide evaluates the multi-dimensional scorecard and returns a decision.
//
// The score is a weighted sum of seven features:
//  1. Eviction pressure (normalised: 0 at 10/s, 1 at 100/s)
//  2. Hit rate degradation (normalised: 0 at 95%, 1 at 70%)
//  3. Memory growth rate (normalised: 0 at 0, 1 at 5%/s)
//  4. Key growth rate (normalised: 0 at 100/s, 1 at 500/s)
//  5. PID setpoint deviation (absolute deviation from target memory ratio)
//  6. MRC miss-ratio (current estimated miss ratio)
//  7. MRC miss-ratio trend (worsening trend pushes score higher)
//
// Cooldown gates prevent oscillation: shrink is suppressed for
// cfg.CooldownWindows after the last pressure event, and expansion
// requires sustained pressure across pressureWindows.
func Decide(stats WindowStats, matrix *FeatureMatrix, w ScoreWeights, cfg DecisionConfig) (Decision, float64) {
	// Compute the weighted pressure score from all seven dimensions.
	score := computeScore(stats, w)

	underPressure := stats.EvictionsPerSec > evictionPressureThreshold ||
		stats.KeysGrowthRate > keysGrowthThreshold

	if !underPressure {
		// ── Shrink gate ──
		if !stats.RehashActive && !stats.MigrationActive &&
			stats.HitRate > shrinkHitRateGate {
			cooldownNeed := cfg.CooldownWindows + 1
			cooldownRecent := matrix.GetRecent(cooldownNeed)
			if len(cooldownRecent) >= cooldownNeed {
				hadRecentPressure := false
				for i := 0; i < cfg.CooldownWindows; i++ {
					if windowUnderPressure(cooldownRecent[i]) {
						hadRecentPressure = true
						break
					}
				}
				if hadRecentPressure {
					return DecisionEvict, score
				}
			}
			quietNeed := cfg.QuietWindows + 1
			quietRecent := matrix.GetRecent(quietNeed)
			if len(quietRecent) >= quietNeed {
				allQuiet := true
				for i := 0; i < cfg.QuietWindows; i++ {
					if windowUnderPressure(quietRecent[i]) {
						allQuiet = false
						break
					}
				}
				if allQuiet {
					return DecisionShrink, score
				}
			}
		}
		return DecisionEvict, score
	}

	// ── Expansion gate ──
	lruFailing := stats.HitRate < hitRateGate
	lockContention := underPressure

	canExpand := !stats.RehashActive && !stats.MigrationActive &&
		stats.MemUsageRatio < memHeadroom &&
		(lruFailing || lockContention)

	if !canExpand {
		return DecisionEvict, score
	}

	need := pressureWindows + 1
	recent := matrix.GetRecent(need)
	if len(recent) < need {
		if score > 0.6 {
			return DecisionMigrate, score
		}
		return DecisionEvict, score
	}

	for i := 0; i < pressureWindows; i++ {
		if !windowUnderPressure(recent[i]) {
			return DecisionEvict, score
		}
	}

	return DecisionMigrate, score
}

// computeScore calculates a 0–1 pressure score from seven weighted features.
func computeScore(stats WindowStats, w ScoreWeights) float64 {
	eScore := clamp01((stats.EvictionsPerSec - 10) / 90)      // 0 at 10/s → 1 at 100/s
	hScore := clamp01((0.95 - stats.HitRate) / 0.25)          // 0 at 95% → 1 at 70%
	mScore := clamp01(stats.MemGrowthRate / 0.05)              // 0 at 0 → 1 at 5%/s
	kScore := clamp01((stats.KeysGrowthRate - 100) / 400)      // 0 at 100/s → 1 at 500/s
	pScore := clamp01(abs(stats.PIDSetpointDeviation))         // 0 at setpoint → 1 far away
	mrcScore := clamp01(stats.MRCMissRatio)                    // raw miss ratio [0,1]
	mrcTrendScore := clamp01(stats.MRCMissRatioTrend + 0.5)    // centre at 0, scale to [0,1]

	score := eScore*w.EvictionPressure +
		hScore*w.HitRate +
		mScore*w.MemGrowth +
		kScore*w.KeysGrowth +
		pScore*w.PIDDeviation +
		mrcScore*w.MRCMissRatio +
		mrcTrendScore*w.MRCTrend

	return clamp01(score)
}

func windowUnderPressure(stats WindowStats) bool {
	return stats.EvictionsPerSec > evictionPressureThreshold ||
		stats.KeysGrowthRate > keysGrowthThreshold
}

func clamp01(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

func abs(v float64) float64 {
	if v < 0 {
		return -v
	}
	return v
}
