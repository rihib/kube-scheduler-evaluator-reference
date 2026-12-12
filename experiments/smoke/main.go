// Command smoke runs small scenarios for checking the evaluator's features by hand: a
// service that the scenario deletes, a service that is never deleted, a job of two
// tasks, and Pods that ask for two kinds of devices at once, and a Pod with a nodeSelector.
// --scenario chooses which one runs. The devices scenario needs a scheduler that chooses
// devices (--schedulers tetris); the constraint scenario is for the schedulers zone-aware
// and zone-blind, which only this command offers.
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
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

type smokeScenario struct {
	events   func() []definition.Event
	adapters []adapter.Adapter
}

var scenarios = map[string]smokeScenario{
	"service":            {events: serviceEvents},
	"unfinished-service": {events: unfinishedServiceEvents},
	"job":                {events: jobEvents},
	"devices":            {events: deviceEvents, adapters: []adapter.Adapter{gpuAdapter, fpgaAdapter}},
	"constraint":         {events: constraintEvents},
}

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

func run(args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("smoke", flag.ContinueOnError)
	fs.SetOutput(stderr)
	scenario := fs.String("scenario", "service", "which scenario to run: "+strings.Join(scenarioNames(), ", "))
	iterations := fs.Int("iterations", 1, "number of times to repeat the run")
	schedulers := fs.String("schedulers", "default", "comma-separated names of the schedulers to run, in order")
	outDir := fs.String("out", "log", "directory each run's transition record is written to")
	metricsURL := fs.String("metrics-url", "", "where to send metrics, e.g. http://localhost:8428 (empty: none are sent)")
	external := fs.Bool("external", false, "run against a real cluster's kube-scheduler (external execution mode); only schedulers that are kube-scheduler without added plugins can run")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	chosen, ok := scenarios[*scenario]
	if !ok {
		fmt.Fprintf(stderr, "smoke: unknown scenario %q (known: %s)\n", *scenario, strings.Join(scenarioNames(), ", "))
		return 2
	}

	return runner.Run(context.Background(), runner.Params{
		Scenario:        runner.Scenario{Name: name + "-" + *scenario, Events: chosen.events()},
		Schedulers:      runner.ParseSchedulers(*schedulers),
		Adapters:        chosen.adapters,
		ExtraSchedulers: schedulersOfThisExperiment(),
		Iterations:      *iterations,
		OutDir:          *outDir,
		Identity:        definition.RunIdentity{InputID: *scenario},
		MetricsURL:      *metricsURL,
		External:        *external,
		Stderr:          stderr,
	})
}

func schedulersOfThisExperiment() runner.Registry {
	return runner.Registry{
		"zone-aware": func([]definition.Event, []adapter.Adapter, fgd.Options) (runner.Assembly, error) {
			return runner.Custom("Zone-aware", "zone-aware", func() (definition.Scheduler, error) { return zoneAwareScheduler{}, nil }), nil
		},
		"zone-blind": func([]definition.Event, []adapter.Adapter, fgd.Options) (runner.Assembly, error) {
			return runner.Custom("Zone-blind", "zone-blind", func() (definition.Scheduler, error) { return zoneBlindScheduler{}, nil }), nil
		},
	}
}

func scenarioNames() []string {
	names := make([]string, 0, len(scenarios))
	for n := range scenarios {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}
