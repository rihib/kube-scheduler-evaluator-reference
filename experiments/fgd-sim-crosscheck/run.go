package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"

	"github.com/pfnet/kube-scheduler-evaluator-reference/experiments/fgd-sim-crosscheck/scenario"
	"github.com/pfnet/kube-scheduler-evaluator-reference/runner"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibabanameorder"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibabarandom"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/tiebreak"
	"github.com/pfnet/kube-scheduler-evaluator/cmd/evaluator"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

const (
	fgdRandomTieBreakName    = "fgd-random-tie-break"
	fgdRandomTieBreakProfile = "FGDRandomTieBreak"
)

func described(description string, builder runner.Builder) runner.Builder {
	return func(events []definition.Event, adapters []adapter.Adapter) (runner.Assembly, error) {
		assembly, err := builder(events, adapters)
		assembly.Description = description
		return assembly, err
	}
}

func runEvaluator(
	args []string, stderr io.Writer,
	recordWriterFactory evaluator.RecordWriterFactory,
	referenceCommitProvider func() (string, error),
) int {
	fs := flag.NewFlagSet("fgd-sim-crosscheck run", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var input inputFlags
	input.register(fs)
	schedulers := fs.String("schedulers", "fgd,"+alibabanameorder.Name, "comma-separated names of the schedulers to run, in order")
	outDir := fs.String("out", "records", "directory each run's transition record is written to")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if !input.validate("run", stderr) {
		return 2
	}
	inputID, ok := input.inputID("run", stderr)
	if !ok {
		return 2
	}
	nodesYAML, podsYAML, err := input.readFiles()
	if err != nil {
		fmt.Fprintf(stderr, "run: %v\n", err)
		return 1
	}
	events, err := scenario.Build(bytes.NewReader(nodesYAML), bytes.NewReader(podsYAML), input.params)
	if err != nil {
		fmt.Fprintf(stderr, "run: %v\n", err)
		return 1
	}

	return runner.Run(context.Background(), runner.Params{
		Scenario:   runner.Scenario{Name: scenarioName, Events: events},
		Schedulers: runner.ParseSchedulers(*schedulers),
		Iterations: 1,
		OutDir:     *outDir,
		Identity:   scenario.Identity(inputID, input.params, scenario.EnvironmentEvaluator),
		Adapters:   []adapter.Adapter{alibaba.Adapter{}},
		ExtraSchedulers: runner.Registry{
			alibabanameorder.Name: runner.AlibabaNameOrder(),
			alibabarandom.Name:    runner.AlibabaRandom(input.params.Seed),
			fgdRandomTieBreakName: described(fgdRandomTieBreakProfile, runner.FGDWithArrivals(fgd.Options{TieBreak: tiebreak.ByRandom(input.params.Seed)}, fgd.BaseRequestsFromEvents)),
		},
		ConfiguredSchedulers: runner.Registry{"fgd": runner.FGDWithArrivals(fgd.Options{TieBreak: tiebreak.ByName()}, fgd.BaseRequestsFromEvents)},
		UnschedulablePolicy:  definition.RejectUnschedulable,
		RecordWriterFactory:  recordWriterFactory,
		ReferenceCommit:      referenceCommitProvider,
		Stderr:               stderr,
	})
}
