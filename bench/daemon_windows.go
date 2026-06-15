//go:build windows

package main

import (
	"fmt"
	"os"
)

// detachProcess is not supported on Windows.
func detachProcess(_ string) {
	fmt.Fprintf(os.Stderr, "detach: --detach is not supported on Windows. Use --daemon instead.\n")
	os.Exit(1)
}
