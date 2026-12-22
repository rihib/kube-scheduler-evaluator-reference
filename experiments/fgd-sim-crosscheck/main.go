package main

import (
	"fmt"
	"io"
	"os"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/cmd/evaluator"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr, nil, nil, nil, nil))
}

func run(
	args []string, stdout, stderr io.Writer,
	recordWriterFactory evaluator.RecordWriterFactory,
	referenceCommitProvider func() (string, error),
	starter processStarter,
	now func() time.Time,
) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "usage: fgd-sim-crosscheck run|convert|compare|seed [flags]")
		return 2
	}
	if starter == nil {
		starter = execStarter{}
	}
	if now == nil {
		now = time.Now
	}
	switch args[0] {
	case "run":
		return runEvaluator(args[1:], stderr, recordWriterFactory, referenceCommitProvider)
	case "convert":
		return runConvert(args[1:], stderr, referenceCommitProvider)
	case "compare":
		return runCompare(args[1:], stdout, stderr)
	case "seed":
		return runSeed(args[1:], stdout, stderr, starter, now)
	default:
		fmt.Fprintf(stderr, "unknown entry %q (known: run, convert, compare, seed)\n", args[0])
		return 2
	}
}
