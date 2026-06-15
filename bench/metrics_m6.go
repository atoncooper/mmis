package main

import (
	"context"
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"time"
)

func runM6() {
	Banner("M6 — Burst Recovery: Steady-State Throughput After Spike")

	type r struct {
		Name     string  `json:"algorithm"`
		Baseline float64 `json:"baseline"`
		Steady   float64 `json:"steady"`
		FinalSh  int64   `json:"final_shards"`
	}
	var results []r

	cfgs := []struct{ name string; f func() (interface{ Run(context.Context, chan<- string) }, *algHarness) }{
		{staticNm(), func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(staticN()); return &staticAlg{h}, h
		}},
			{"LF-Redis(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
				h := newAlgHarness(4); return newRedisLF(h), h
			}},
			{"LF-MC(4->N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
				h := newAlgHarness(4); return newMCLF(h), h
			}},
		{"Naive(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return &naiveAlg{h: h, lastTime: time.Now()}, h
		}},
		{"CooldownOnly(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return &cooldownOnlyAlg{h: h}, h
		}},
		{"MBR(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return &mbrAlg{h: h}, h
		}},
		{"SHARDS(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newShardsAlg(h), h
		}},
		{"Cuki(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newCukiAlg(h), h
		}},
		{"DAC(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newDACAlg(h), h
		}},
		{"MTR(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newMTRAlg(h), h
		}},
		{"Aleph(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newAlephAlg(h), h
		}},
		{"MC(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newMCAlg(h), h
		}},
		{"CHM(4→N)", func() (interface{ Run(context.Context, chan<- string) }, *algHarness) {
			h := newAlgHarness(4); return newCHMAlg(h), h
		}},
	}

	for _, cf := range cfgs {
		fmt.Printf("  %s:\n", cf.name)
		alg, h := cf.f(); defer h.stop()
		ctx, cancel := context.WithCancel(context.Background())
		decCh := make(chan string, 64)
		algDone := make(chan struct{})
		go func() {
			defer close(algDone)
			alg.Run(ctx, decCh)
		}()
		go func() { for range decCh {} }()

		stop := make(chan struct{}); var wg sync.WaitGroup
		runZipfLoad(h, *goroutines, stop, &wg)

		// Warmup + GC before baseline measurement
		time.Sleep(2 * time.Second)
		runtime.GC()

		time.Sleep(1 * time.Second)
		prev := h.ops.Load()
		time.Sleep(2 * time.Second)
		baseline := float64(h.ops.Load()-prev) / 2.0
		fmt.Printf("    baseline: %.0f ops/s\n", baseline)

		rng := rand.New(rand.NewSource(time.Now().UnixNano()))
		t0 := time.Now()
		for i := 0; i < 100000; i++ {
			h.cache.Set(genKey(i+2000000), genVal(rng), 0)
		}
		fmt.Printf("    spike: %v\n", time.Since(t0).Round(time.Millisecond))
		close(stop)
		wg.Wait()

		// Post-spike recovery measurement under the same offered load as baseline.
		stop2 := make(chan struct{}); var wg2 sync.WaitGroup
		runZipfLoad(h, *goroutines, stop2, &wg2)
		time.Sleep(5 * time.Second)
		runtime.GC()
		time.Sleep(5 * time.Second)

		var measures []float64
		for w := 0; w < 3; w++ {
			prev = h.ops.Load()
			time.Sleep(3 * time.Second)
			measures = append(measures, float64(h.ops.Load()-prev)/3.0)
		}
		_, std := meanStddev(measures)
		steady := (measures[0] + measures[1] + measures[2]) / 3.0
		close(stop2)
		wg2.Wait()
		cancel()
		<-algDone
		close(decCh)
		h.sample()

		results = append(results, r{Name: cf.name, Baseline: baseline, Steady: steady, FinalSh: h.shards.Load()})
		fmt.Printf("    steady=%.0f±%.0f/s (%.0f%%) shards=%d\n", steady, std, steady/baseline*100, h.shards.Load())
	}
	saveJSON("m6", results)

	fmt.Println()
	fmt.Println("  ──────────────────────────────────────────────────────────────────────")
	fmt.Printf("  %-14s │ %10s │ %10s │ %10s │ %8s\n", "Algorithm", "Baseline/s", "Steady/s", "%Baseline", "Shards")
	fmt.Println("  ──────────────────────────────────────────────────────────────────────")
	for _, rr := range results {
		fmt.Printf("  %-14s │ %10.0f │ %10.0f │ %9.0f%% │ %8d\n",
			rr.Name, rr.Baseline, rr.Steady, rr.Steady/rr.Baseline*100, rr.FinalSh)
	}
	fmt.Println("  ──────────────────────────────────────────────────────────────────────")
	fmt.Println("  Key: MBR, SHARDS, Cuki expand → higher post-spike throughput. Static stays capped.")
	fmt.Println()
}
