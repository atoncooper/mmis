//go:build !windows

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// detachProcess re-execs the current binary in a new session (detached from
// the terminal) and exits the parent.  The child inherits the same arguments
// minus --detach.  stdout/stderr are redirected to <dir>/run.log.
func detachProcess(dir string) {
	exe, err := os.Executable()
	if err != nil {
		fmt.Fprintf(os.Stderr, "detach: cannot find executable: %v\n", err)
		os.Exit(1)
	}

	// Build args without --detach, and ensure --daemon is present.
	var args []string
	hasDaemon := false
	for _, a := range os.Args[1:] {
		if a == "--daemon" || a == "--daemon=true" {
			hasDaemon = true
		}
		if a != "--detach" && a != "--detach=true" {
			args = append(args, a)
		}
	}
	if !hasDaemon {
		args = append(args, "--daemon")
	}

	logPath := filepath.Join(dir, "run.log")
	f, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "detach: cannot open log file %s: %v\n", logPath, err)
		os.Exit(1)
	}

	attr := &os.ProcAttr{
		Dir:   ".",
		Env:   os.Environ(),
		Files: []*os.File{os.Stdin, f, f},
		Sys: &syscall.SysProcAttr{
			Setsid: true, // create new session, detach from terminal
		},
	}

	proc, err := os.StartProcess(exe, append([]string{exe}, args...), attr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "detach: failed to start child: %v\n", err)
		f.Close()
		os.Exit(1)
	}

	fmt.Printf("Detached.  PID: %d  Log: %s  Status: %s\n",
		proc.Pid, logPath, filepath.Join(dir, "status.json"))
	f.Close()
	os.Exit(0)
}
