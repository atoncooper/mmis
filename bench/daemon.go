package main

import (
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

// daemonState tracks the background execution state.
type daemonState struct {
	mu           sync.Mutex
	pidFile      string
	statusFile   string
	totalMetrics int
	completed    int
	current      string
	startedAt    time.Time
	shuttingDown bool
}

var daemon *daemonState

// initDaemon sets up daemon mode: PID file, signal handlers, status file.
func initDaemon(dir string, totalMetrics int) {
	daemon = &daemonState{
		pidFile:      filepath.Join(dir, "bench.pid"),
		statusFile:   filepath.Join(dir, "status.json"),
		totalMetrics: totalMetrics,
		startedAt:    time.Now(),
	}

	pid := os.Getpid()
	if err := os.WriteFile(daemon.pidFile, []byte(fmt.Sprintf("%d\n", pid)), 0644); err != nil {
		fmt.Fprintf(os.Stderr, "daemon: failed to write PID file: %v\n", err)
	}
	logInfo("Daemon mode: PID=%d  pid_file=%s", pid, daemon.pidFile)

	// Ignore SIGHUP so the process survives terminal disconnection.
	signal.Ignore(syscall.SIGHUP)

	// Register signal handlers for graceful shutdown.
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)

	go func() {
		sig := <-sigCh
		logInfo("Received signal %v — initiating graceful shutdown (send again to force)", sig)
		daemon.mu.Lock()
		daemon.shuttingDown = true
		daemon.mu.Unlock()

		// Second signal → force exit.
		sig = <-sigCh
		fmt.Fprintf(os.Stderr, "\n[%s] %-5s Second signal %v — forcing exit\n",
			time.Now().Format("2006-01-02 15:04:05.000"), "FATAL", sig)
		CleanupDaemon()
		closeLogger()
		os.Exit(1)
	}()

	daemon.writeStatus()
}


// IsShuttingDown reports whether a shutdown signal has been received.
func IsShuttingDown() bool {
	if daemon == nil {
		return false
	}
	daemon.mu.Lock()
	defer daemon.mu.Unlock()
	return daemon.shuttingDown
}

// SetCurrentMetric updates the currently-running metric name.
func SetCurrentMetric(name string) {
	if daemon == nil {
		return
	}
	daemon.mu.Lock()
	daemon.current = name
	daemon.mu.Unlock()
	daemon.writeStatus()
}

// MarkComplete marks a metric as finished and updates the progress.
func MarkComplete(name string) {
	if daemon == nil {
		return
	}
	daemon.mu.Lock()
	daemon.completed++
	daemon.current = ""
	daemon.mu.Unlock()
	daemon.writeStatus()
	logInfo("Progress: %d/%d metrics completed", daemon.completed, daemon.totalMetrics)
}

// daemonStatusJSON is the structure written to the status file.
type daemonStatusJSON struct {
	PID         int     `json:"pid"`
	StartedAt   string  `json:"started_at"`
	ElapsedMin  float64 `json:"elapsed_min"`
	Total       int     `json:"total_metrics"`
	Completed   int     `json:"completed"`
	Current     string  `json:"current_metric"`
	ProgressPct float64 `json:"progress_pct"`
	ShuttingDown bool   `json:"shutting_down"`
}

func (d *daemonState) writeStatus() {
	if d == nil || d.statusFile == "" {
		return
	}
	d.mu.Lock()
	s := daemonStatusJSON{
		PID:          os.Getpid(),
		StartedAt:    d.startedAt.Format(time.RFC3339),
		ElapsedMin:   time.Since(d.startedAt).Minutes(),
		Total:        d.totalMetrics,
		Completed:    d.completed,
		Current:      d.current,
		ShuttingDown: d.shuttingDown,
	}
	d.mu.Unlock()

	if s.Total > 0 {
		s.ProgressPct = float64(s.Completed) / float64(s.Total) * 100
	}

	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return
	}
	// Atomic write: temp file + rename
	tmp := d.statusFile + ".tmp"
	os.WriteFile(tmp, data, 0644)
	os.Rename(tmp, d.statusFile)
}

// CleanupDaemon removes the PID file and writes a final status.
func CleanupDaemon() {
	if daemon == nil {
		return
	}
	daemon.mu.Lock()
	daemon.current = ""
	daemon.mu.Unlock()
	daemon.writeStatus()

	if daemon.pidFile != "" {
		os.Remove(daemon.pidFile)
		logInfo("Daemon: removed PID file %s", daemon.pidFile)
	}
}
