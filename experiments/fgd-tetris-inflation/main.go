package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"strings"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/experiments/fgd-tetris-inflation/scenario"
	"github.com/pfnet/kube-scheduler-evaluator-reference/runner"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
	"github.com/pfnet/kube-scheduler-evaluator/cmd/evaluator"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stderr, nil, nil))
}

func run(
	args []string, stderr io.Writer,
	recordWriterFactory evaluator.RecordWriterFactory,
	referenceCommitProvider func() (string, error),
) int {
	fs := flag.NewFlagSet("fgd-tetris-inflation", flag.ContinueOnError)
	fs.SetOutput(stderr)

	nodesPath := fs.String("nodes", ".cache/clusterdata/openb_node_list_all_node.csv", "openb node list CSV")
	podsPath := fs.String("pods", ".cache/clusterdata/openb_pod_list_default.csv", "openb pod list CSV")
	seed := fs.Int64("seed", 42, "seed for shuffling the pods and choosing the pods to copy")
	inflation := fs.Float64("inflation", 1.3, "how many times the cluster's GPU capacity the pods' GPU requests are added up to")
	interval := fs.Duration("interval", 100*time.Microsecond, "wait between two pod submissions")
	durationScale := fs.Float64("duration-scale", 1, "multiplier of every pod's execution duration")
	iterations := fs.Int("iterations", 1, "number of times to repeat the run")
	schedulers := fs.String("schedulers", "fgd,tetris", "comma-separated names of the schedulers to run, in order")
	outDir := fs.String("out", "records", "directory each run's transition record is written to")
	metricsURL := fs.String("metrics-url", "", "where to send metrics (empty: none are sent)")
	external := fs.Bool("external", false, "run against a real cluster's kube-scheduler (external execution mode); only schedulers that are kube-scheduler without added plugins can run")
	fgdOriginal := fs.String("fgd-original", "", "comma-separated points at which FGD does what the public implementation (hkust-adsl/kubernetes-scheduler-simulator) does instead of what this port does: tie-break")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	if !isPositiveFinite(*inflation) {
		fmt.Fprintf(stderr, "run: --inflation must be a positive finite number, got %v\n", *inflation)
		return 2
	}
	if !isPositiveFinite(*durationScale) {
		fmt.Fprintf(stderr, "run: --duration-scale must be a positive finite number, got %v\n", *durationScale)
		return 2
	}
	if *interval <= 0 {
		fmt.Fprintf(stderr, "run: --interval must be greater than 0, got %v: every pod would be created at the same time\n", *interval)
		return 2
	}

	fgdOptions, err := fgd.ParseOriginal(*fgdOriginal, *seed)
	if err != nil {
		fmt.Fprintf(stderr, "run: --fgd-original: %v\n", err)
		return 2
	}

	nodesCSV, err := os.ReadFile(*nodesPath)
	if err != nil {
		fmt.Fprintf(stderr, "run: %v\n", err)
		return 1
	}
	podsCSV, err := os.ReadFile(*podsPath)
	if err != nil {
		fmt.Fprintf(stderr, "run: %v\n", err)
		return 1
	}

	inputID, err := clusterdata.OpenbInputID(*podsPath)
	if err != nil {
		fmt.Fprintf(stderr, "run: %v\n", err)
		return 2
	}

	params := scenario.Params{Seed: *seed, Inflation: *inflation, Interval: *interval, DurationScale: *durationScale}
	events, err := scenario.Build(strings.NewReader(string(nodesCSV)), strings.NewReader(string(podsCSV)), params)
	if errors.Is(err, scenario.ErrSubmissionNotBeforeShortestPodFinishes) {
		fmt.Fprintf(stderr, "run: %v\n", err)
		return 2
	}
	if err != nil {
		fmt.Fprintf(stderr, "run: %v\n", err)
		return 1
	}

	return runner.Run(context.Background(), runner.Params{
		Scenario:             runner.Scenario{Name: scenarioName(*inflation, fgdOptions), Events: events},
		Schedulers:           runner.ParseSchedulers(*schedulers),
		Iterations:           *iterations,
		OutDir:               *outDir,
		Identity:             scenario.Identity(inputID, params),
		Adapters:             []adapter.Adapter{alibaba.Adapter{}},
		MetricsURL:           *metricsURL,
		External:             *external,
		ConfiguredSchedulers: runner.Registry{"fgd": runner.FGDWithArrivals(fgdOptions, fgd.BaseRequestsFromEvents)},
		RecordWriterFactory:  recordWriterFactory,
		ReferenceCommit:      referenceCommitProvider,
		Stderr:               stderr,
	})
}

func isPositiveFinite(v float64) bool {
	return v > 0 && !math.IsInf(v, 0)
}

func scenarioName(inflation float64, fgdOptions fgd.Options) string {
	name := "fgd-tetris-inflation-" + clusterdata.IDPart(inflation)
	if matched := fgdOptions.OriginalNames(); len(matched) > 0 {
		name += "-orig-" + strings.Join(matched, "-")
	}
	return name
}
