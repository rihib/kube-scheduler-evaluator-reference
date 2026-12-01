package main

import (
	"io"

	"github.com/pfnet/kube-scheduler-evaluator/cmd/evaluator"
)

func main() {}

func run(args []string, stderr io.Writer, recordWriterFactory evaluator.RecordWriterFactory, referenceCommitProvider func() (string, error)) int {
	return 1
}
