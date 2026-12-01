// Command example runs upstream's simple example scenario, a starting point for
// writing a scenario of your own, with the schedulers named by --schedulers
// (kube-scheduler's default profile unless told otherwise).
package main

import (
	"context"
	"flag"
	"io"
	"os"

	"github.com/pfnet/kube-scheduler-evaluator-reference/runner"
	"github.com/pfnet/kube-scheduler-evaluator/cmd/evaluator"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stderr, nil, nil))
}

// run parses args in the same shape as the real command line and runs the scenario.
// recordWriterFactory and referenceCommitProvider are injected so tests can pass Fakes;
// nil selects their real implementations.
func run(
	args []string, stderr io.Writer,
	recordWriterFactory evaluator.RecordWriterFactory,
	referenceCommitProvider func() (string, error),
) int {
	fs := flag.NewFlagSet("example", flag.ContinueOnError)
	fs.SetOutput(stderr)
	iterations := fs.Int("iterations", 3, "number of times to repeat the run")
	schedulers := fs.String("schedulers", "default", "comma-separated names of the schedulers to run, in order")
	outDir := fs.String("out", "log", "directory each run's transition record is written to")
	metricsURL := fs.String("metrics-url", "", "where to send metrics, e.g. http://localhost:8428 (empty: none are sent)")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	return runner.Run(context.Background(), runner.Params{
		Scenario:            runner.Scenario{Name: name, Events: scenarioEvents()},
		Schedulers:          runner.ParseSchedulers(*schedulers),
		Iterations:          *iterations,
		OutDir:              *outDir,
		MetricsURL:          *metricsURL,
		RecordWriterFactory: recordWriterFactory,
		ReferenceCommit:     referenceCommitProvider,
		Stderr:              stderr,
	})
}
