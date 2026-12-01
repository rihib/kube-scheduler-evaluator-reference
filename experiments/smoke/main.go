// Command smoke runs small scenarios for checking the evaluator's features by hand: a
// service, a service that is never deleted, and a job of two tasks.
package main

import (
	"io"
	"os"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

// run parses args in the same shape as the real command line and runs the scenario
// that --scenario names.
func run(args []string, stderr io.Writer) int {
	return 0
}
