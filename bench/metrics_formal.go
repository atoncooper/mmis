package main

import "math"

// ── Formal Stability Metrics ──────────────────────────────────────────────
//
// These compute paper-grade quantitative measures from time-series data
// collected by the stability experiments (S1–S6).

// OscillationIndex computes OI = (1/T) * Σ|S_{t+1} - S_t|
// from a shard-count time series. Zero means perfectly stable.
func OscillationIndex(shardSeries []int) float64 {
	if len(shardSeries) < 2 {
		return 0
	}
	var sum float64
	for i := 1; i < len(shardSeries); i++ {
		sum += math.Abs(float64(shardSeries[i] - shardSeries[i-1]))
	}
	return sum / float64(len(shardSeries)-1)
}

// TailAmplification computes TA = P99_during / P99_baseline.
// Values > 1 indicate latency inflation during resize.
func TailAmplification(p99Baseline, p99During float64) float64 {
	if p99Baseline <= 0 {
		return 1
	}
	return p99During / p99Baseline
}

// ResizeEfficiency computes Er = ΔThroughput / ΔMemory.
// Higher values mean more throughput gained per unit memory cost.
// ΔThroughput = throughput_after - throughput_before (ops/s)
// ΔMemory = memory_after - memory_before (MB)
func ResizeEfficiency(opsBefore, opsAfter, memBefore, memAfter float64) float64 {
	deltaOps := opsAfter - opsBefore
	deltaMem := memAfter - memBefore
	if deltaMem <= 0 {
		return 0 // no memory cost = infinitely efficient
	}
	return deltaOps / deltaMem
}

// StabilityCoefficient computes SC = 1 - CV = 1 - σ/μ.
// Ranges [0,1]; 1 = perfectly stable, 0 = maximally jittery.
func StabilityCoefficient(mean, stddev float64) float64 {
	if mean <= 0 {
		return 0
	}
	cv := stddev / mean
	if cv > 1 {
		return 0
	}
	return 1 - cv
}

// RecoveryRatio computes RR = steady_state_throughput / baseline_throughput.
// Values >= 1 indicate full recovery.
func RecoveryRatio(baseline, steady float64) float64 {
	if baseline <= 0 {
		return 0
	}
	return steady / baseline
}
