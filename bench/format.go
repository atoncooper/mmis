package main

import (
	"fmt"
	"strings"
)

// ── Output formatting helpers ─────────────────────────────────────────

const width = 86

// Banner prints a metric banner.
func Banner(title string) {
	fmt.Println(strings.Repeat("=", width))
	fmt.Printf("  %s\n", title)
	fmt.Println(strings.Repeat("=", width))
}

// Header prints the top banner for the entire run.
func Header() {
	fmt.Println(strings.Repeat("#", width))
	fmt.Printf("#  Algorithm Comparison – val=%dB  maxSize=%d\n", *valSize, cacheMaxSize)
	fmt.Println(strings.Repeat("#", width))
}

// Footer prints the closing banner.
func Footer() {
	fmt.Println(strings.Repeat("#", width))
	fmt.Println("#  Done.")
	fmt.Println(strings.Repeat("#", width))
}

// Sep prints a thin separator line.
func Sep() { fmt.Println(strings.Repeat("-", width)) }

// TblHdr prints a table header row.
func TblHdr(cols ...string) {
	fmt.Println(strings.Repeat("-", width))
	hdr := strings.Join(cols, " │ ")
	fmt.Printf("  %s\n", hdr)
	fmt.Println(strings.Repeat("-", width))
}

// TblRow prints a table data row.
func TblRow(cols ...string) {
	row := strings.Join(cols, " │ ")
	fmt.Printf("  %s\n", row)
}

// TblEnd prints a table closing line and key note.
func TblEnd(note string) {
	fmt.Println(strings.Repeat("-", width))
	fmt.Println("  Key:", note)
	fmt.Println()
}

// R prints a right-aligned column using Sprintf format.
func R(format string, args ...interface{}) string {
	return fmt.Sprintf(format, args...)
}
