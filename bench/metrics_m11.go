package main

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/atoncooper/mmis/mmis"
)

// M11 — Decision-Interval Sensitivity & Regression Analysis
//
// Systematically varies the MBR decision-loop interval and checks convergence
// stability under the same oscillation-prone workload.
//
// Parameter varied:
//   decision interval: 200, 500, 1000, 2000 ms
//
// Usage:
//   go run . --metric=m11 --val-size=16384

func runM11() {
	Banner("M11 — Decision-Interval Sensitivity & Regression Analysis")

	intervals := []int{200, 500, 1000, 2000}

	type result struct {
		IntervalMS int   `json:"interval_ms"`
		Exp        int   `json:"expansions"`
		Shr        int   `json:"shrinks"`
		FinalSh    int64 `json:"final_shards"`
	}
	var all []result

	fmt.Println("  Varying decision interval:")
	for _, v := range intervals {
		cfg := mmis.MigratorConfig{
			CheckInterval:       100 * time.Millisecond,
			MaxMigrationTime:    2 * time.Minute,
			PauseOnCPUThreshold: 0.95,
			PauseOnMemThreshold: 0.95,
			TargetLoadPerShard:  targetPerShd,
			TargetMemoryPerShard: targetMemPerShd,
			MinShards:           minShards,
			MaxShards:           maxShards,
		}
		interval := time.Duration(v) * time.Millisecond
		h := newAlgHarness(4)
		pid := mmis.NewPIDController(mmis.DefaultPIDConfig())
		matrix := mmis.NewFeatureMatrix(120)
		provider := mmis.NewDefaultStatsProvider(h.cache, h.mon, pid)
		h.cache.SetObserver(provider.Observer())

		decCh := make(chan mmis.DecisionEvent, 32)
		execCh := make(chan mmis.DecisionEvent, 32)
		ctx, cancel := context.WithCancel(context.Background())

		var decDone, execDone, fwdDone sync.WaitGroup

		w := mmis.DefaultWeights()
		decDone.Add(1)
		go func() {
			defer decDone.Done()
			mmis.RunDecisionLoop(ctx, provider, matrix, decCh,
				mmis.WithInterval(interval), mmis.WithMatrixCapacity(120),
				mmis.WithPID(mmis.DefaultPIDConfig()), mmis.WithWeights(w),
				mmis.WithMigratorConfig(cfg))
		}()

		execDone.Add(1)
		go func() {
			defer execDone.Done()
			mmis.RunMigrationExecutor(ctx, execCh, h.cache, h.mon, provider, cfg)
		}()

		var log []string
		fwdDone.Add(1)
		go func() {
			defer fwdDone.Done()
			for e := range decCh {
				select {
				case execCh <- e:
				case <-ctx.Done():
					return
				default:
				}
				h.sample()
				log = append(log, fmt.Sprintf("MBR %s", e.Decision))
			}
		}()

		for cycle := 0; cycle < 6; cycle++ {
			ks := 200000
			if cycle%2 == 1 {
				ks = 5000
			}
			stop := make(chan struct{})
			var wg sync.WaitGroup
			runZipfLoadWithKeyRange(h, *goroutines, ks, stop, &wg)
			time.Sleep(6 * time.Second)
			close(stop)
			wg.Wait()
		}

		cancel()
		decDone.Wait()
		close(decCh)
		fwdDone.Wait()
		execDone.Wait()
		close(execCh)
		h.sample()

		exp, shr := 0, 0
		for _, m := range log {
			if strings.Contains(m, "MIGRATE") {
				exp++
			}
			if strings.Contains(m, "SHRINK") {
				shr++
			}
		}

		all = append(all, result{IntervalMS: v, Exp: exp, Shr: shr, FinalSh: h.shards.Load()})
		stable := "stable ✓"
		if shr > 0 {
			stable = "oscillates ✗"
		}
		fmt.Printf("    interval_ms=%-4d  exp=%d  shr=%d  finalSh=%d  %s\n",
			v, exp, shr, h.shards.Load(), stable)
		h.stop()
	}

	fmt.Println()
	TblHdr(R("%-12s", "Param"), R("%6s", "Value"), R("%5s", "Exp"),
		R("%5s", "Shr"), R("%8s", "FinalSh"), "Verdict")
	for _, r := range all {
		v := "stable ✓"
		if r.Shr > 0 {
			v = "oscillates ✗"
		}
		TblRow(R("%-12s", "interval_ms"), R("%6d", r.IntervalMS),
			R("%5d", r.Exp), R("%5d", r.Shr),
			R("%8d", r.FinalSh), v)
	}
	TblEnd("MBR should remain stable across a reasonable decision-interval range.")
	fmt.Println("  Key: This experiment varies the actual MBR decision-loop interval.")
	fmt.Println("       If any interval oscillates, it indicates a timing-sensitivity boundary.")
	fmt.Println()

	saveJSON("m11", all)
}
