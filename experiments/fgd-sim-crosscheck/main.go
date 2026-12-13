package main

import (
	"fmt"
	"io"
	"os"

	"github.com/pfnet/kube-scheduler-evaluator/cmd/evaluator"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr, nil, nil))
}

func run(
	args []string, stdout, stderr io.Writer,
	recordWriterFactory evaluator.RecordWriterFactory,
	referenceCommitProvider func() (string, error),
) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "usage: fgd-sim-crosscheck run|convert|compare [flags]")
		return 2
	}
	switch args[0] {
	case "run":
		return runEvaluator(args[1:], stderr, recordWriterFactory, referenceCommitProvider)
	case "convert":
		return runConvert(args[1:], stderr, referenceCommitProvider)
	case "compare":
		return runCompare(args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "unknown entry %q (known: run, convert, compare)\n", args[0])
		return 2
	}
}
