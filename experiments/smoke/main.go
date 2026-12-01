// Command smoke runs small scenarios for checking the evaluator's features by hand: a
// service that the scenario deletes, a service that is never deleted, and a job of two
// tasks. --scenario chooses which one runs.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"

	"github.com/pfnet/kube-scheduler-evaluator-reference/runner"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

// scenarios maps the name --scenario takes to the events it runs.
var scenarios = map[string]func() []definition.Event{
	"service":            serviceEvents,
	"unfinished-service": unfinishedServiceEvents,
	"job":                jobEvents,
}

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

// run parses args in the same shape as the real command line and runs the scenario
// that --scenario names.
func run(args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("smoke", flag.ContinueOnError)
	fs.SetOutput(stderr)
	scenario := fs.String("scenario", "service", "which scenario to run: "+strings.Join(scenarioNames(), ", "))
	iterations := fs.Int("iterations", 1, "number of times to repeat the run")
	schedulers := fs.String("schedulers", "default", "comma-separated names of the schedulers to run, in order")
	outDir := fs.String("out", "log", "directory each run's transition record is written to")
	metricsURL := fs.String("metrics-url", "", "where to send metrics, e.g. http://localhost:8428 (empty: none are sent)")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	events, ok := scenarios[*scenario]
	if !ok {
		fmt.Fprintf(stderr, "smoke: unknown scenario %q (known: %s)\n", *scenario, strings.Join(scenarioNames(), ", "))
		return 2
	}

	return runner.Run(context.Background(), runner.Params{
		Scenario:   runner.Scenario{Name: name + "-" + *scenario, Events: events()},
		Schedulers: runner.ParseSchedulers(*schedulers),
		Iterations: *iterations,
		OutDir:     *outDir,
		Identity:   definition.RunIdentity{InputID: *scenario},
		MetricsURL: *metricsURL,
		Stderr:     stderr,
	})
}

func scenarioNames() []string {
	names := make([]string, 0, len(scenarios))
	for n := range scenarios {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}
