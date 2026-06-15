package main

import (
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

// LogLevel represents the severity of a log message.
type LogLevel int

const (
	LogInfo  LogLevel = iota
	LogWarn
	LogError
)

func (l LogLevel) String() string {
	switch l {
	case LogInfo:
		return "INFO"
	case LogWarn:
		return "WARN"
	case LogError:
		return "ERROR"
	default:
		return "????"
	}
}

// Logger writes timestamped messages to stdout and a log file.
type Logger struct {
	mu   sync.Mutex
	w    io.Writer
	file *os.File
}

var logr *Logger

func initLogger(dir string) error {
	path := dir + "/run.log"
	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("failed to create log file: %w", err)
	}
	logr = &Logger{
		w:    io.MultiWriter(os.Stdout, f),
		file: f,
	}
	return nil
}

func (l *Logger) log(level LogLevel, format string, args ...interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	ts := time.Now().Format("2006-01-02 15:04:05.000")
	msg := fmt.Sprintf(format, args...)
	fmt.Fprintf(l.w, "[%s] %-5s %s\n", ts, level.String(), msg)
}

func logInfo(format string, args ...interface{}) {
	if logr != nil {
		logr.log(LogInfo, format, args...)
	}
}

func logWarn(format string, args ...interface{}) {
	if logr != nil {
		logr.log(LogWarn, format, args...)
	}
}

func logError(format string, args ...interface{}) {
	if logr != nil {
		logr.log(LogError, format, args...)
	}
}

// closeLogger closes the log file.
func closeLogger() {
	if logr != nil && logr.file != nil {
		logr.file.Close()
	}
}

// saveDecisionLog writes algorithm decision logs to a JSON file.
func saveDecisionLog(metric string, entries []string) {
	if coll == nil {
		return
	}
	saveJSON(metric+"_decisions", entries)
}
