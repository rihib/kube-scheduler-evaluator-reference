package main

import (
	"io"
	"os"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

// run parses args in the same shape as cmd/run (the --nodes/--pods/--seed/
// --rho/--shrink flags that build the same input version a run already
// produced its --record from), plus --record and --output, and writes
// --record's fragmentation time series to --output as CSV.
func run(args []string, stderr io.Writer) int {
	return 0
}
