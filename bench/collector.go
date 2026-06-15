package main

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

var coll *Collector

// Collector gathers structured results and invokes the Python plotter.
type Collector struct {
	dir string
}

// MetricResult is the envelope written to each JSON file.
type MetricResult struct {
	Metric    string      `json:"metric"`
	Timestamp string      `json:"timestamp"`
	Config    MetricCfg   `json:"config"`
	Results   interface{} `json:"results"`
}

// MetricCfg records the configuration under which a metric ran.
type MetricCfg struct {
	ValSize      int    `json:"val_size"`
	StaticShards int    `json:"static_shards"`
	CacheMaxSize int    `json:"cache_max_size"`
	Repeats      int    `json:"repeats,omitempty"`
	M1Cycles     int    `json:"m1_cycles,omitempty"`
	Workload     string `json:"workload,omitempty"`
	MemLimit     int    `json:"mem_limit,omitempty"`
	CPULimit     int    `json:"cpu_limit,omitempty"`
}

func currentCfg() MetricCfg {
	return MetricCfg{
		ValSize:      *valSize,
		StaticShards: *staticShards,
		CacheMaxSize: cacheMaxSize,
		Repeats:      *repeats,
		M1Cycles:     *m1Cycles,
		Workload:     *workload,
		MemLimit:     *memLimit,
		CPULimit:     *cpuLimit,
	}
}

// initCollector creates the timestamped output directory and logger.
func initCollector() {
	ts := time.Now().Format("2006-01-02_150405")
	dir := filepath.Join(*outputDir, ts)
	os.MkdirAll(dir, 0755)
	coll = &Collector{dir: dir}
	if err := initLogger(dir); err != nil {
		fmt.Fprintf(os.Stderr, "collector: logger init failed: %v\n", err)
	}
	fmt.Printf("# Data dir: %s\n", dir)
	logInfo("Session started — data dir: %s", dir)
}

// saveJSON writes a metric's results as JSON to the output directory.
func saveJSON(metric string, results interface{}) {
	if coll == nil {
		return
	}
	r := MetricResult{
		Metric:    metric,
		Timestamp: time.Now().Format(time.RFC3339),
		Config:    currentCfg(),
		Results:   results,
	}
	path := filepath.Join(coll.dir, metric+".json")
	f, err := os.Create(path)
	if err != nil {
		logError("saveJSON %s: %v", metric, err)
		return
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	if err := enc.Encode(r); err != nil {
		logError("saveJSON %s: %v", metric, err)
	}
	logInfo("Saved %s.json", metric)
}

// runPythonPlots invokes the Python plotting script on the collected data.
func runPythonPlots() {
	if coll == nil {
		return
	}
	script := filepath.Join(".", "plot_benchmarks.py")
	if _, err := os.Stat(script); err != nil {
		logInfo("Python plotting skipped: %s not found", script)
		closeLogger()
		return
	}
	fmt.Println(strings.Repeat("#", 90))
	fmt.Println("# Running Python plotting...")
	cmd := exec.Command("python", script, "--input", coll.dir)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		logError("Python plotter failed: %v", err)
	}
	logInfo("Python plotting complete")
	closeLogger()
}
