// Package runner runs one experiment's scenario through kube-scheduler-evaluator once
// for each scheduler an experimenter names, in the order named.
package runner

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/consts"
	"github.com/pfnet/kube-scheduler-evaluator/cmd/evaluator"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
)

// Scenario is the input an experiment feeds every scheduler: the events (node and job
// creations and deletions) in the order they happen.
type Scenario struct {
	Name   string
	Events []definition.Event
}

// Params is everything Run needs from an experiment's entry point.
type Params struct {
	Scenario   Scenario
	Schedulers []string
	Iterations int
	OutDir     string

	// Identity carries the input's part of each record's header (trace, seed, rho);
	// Run fills in the reference commit and the scheduler's description.
	Identity definition.RunIdentity
	// Header and Adapter are accepted for the evaluator to receive once it can use
	// them; Run does not pass them on yet.
	Header  map[string]string
	Adapter any

	// MetricsURL is where metrics are sent. Empty means no metrics are sent.
	MetricsURL string

	// RecordWriterFactory and ReferenceCommit replace where records are written and
	// how the reference repository's commit is found; nil selects the real ones.
	RecordWriterFactory evaluator.RecordWriterFactory
	ReferenceCommit     func() (string, error)
	// EvaluatorCommit replaces how the evaluator finds its own commit; nil selects the
	// real one. A test binary of this package carries no module information to find
	// it from.
	EvaluatorCommit func() (string, error)

	Stderr io.Writer
}

// ParseSchedulers splits a comma-separated list of scheduler names, trimming blanks and
// dropping empty names.
func ParseSchedulers(list string) []string {
	var names []string
	for _, n := range strings.Split(list, ",") {
		if n = strings.TrimSpace(n); n != "" {
			names = append(names, n)
		}
	}
	return names
}

// Run runs p.Scenario once per scheduler in p.Schedulers, in the order named, and
// returns the process exit code. Nothing runs if any scheduler is unknown, p.Iterations
// is below 1, or the reference commit cannot be found.
//
// Each run gets its own evaluator, so its elapsed time is printed on p.Stderr, and its
// records are told apart by their scenarioID, "<scenario name>-<scheduler name>".
func Run(ctx context.Context, p Params) int {
	stderr := p.Stderr
	if stderr == nil {
		stderr = io.Discard
	}
	fail := func(code int, format string, args ...any) int {
		fmt.Fprintf(stderr, "run: "+format+"\n", args...)
		return code
	}

	if p.Iterations < 1 {
		return fail(2, "iterations must be at least 1, got %d", p.Iterations)
	}
	if len(p.Schedulers) == 0 {
		return fail(2, "no scheduler was named")
	}
	registry := DefaultRegistry()
	assemblies := make([]Assembly, 0, len(p.Schedulers))
	for _, name := range p.Schedulers {
		build, err := registry.lookup(name)
		if err != nil {
			return fail(2, "%v", err)
		}
		assembly, err := build(p.Scenario.Events)
		if err != nil {
			return fail(1, "%v", err)
		}
		assemblies = append(assemblies, assembly)
	}

	commitProvider := p.ReferenceCommit
	if commitProvider == nil {
		commitProvider = ReferenceCommit
	}
	commit, err := commitProvider()
	if err != nil {
		return fail(1, "failed to get reference commit: %v", err)
	}

	// evaluator.WithRecordWriterFactory takes priority over WithRecordOutputDir, so
	// WithRecordOutputDir can always be set and only overridden by a test's Fake.
	cfgOpts := []evaluator.ConfigOption{evaluator.WithRecordOutputDir(p.OutDir)}
	if p.RecordWriterFactory != nil {
		cfgOpts = append(cfgOpts, evaluator.WithRecordWriterFactory(p.RecordWriterFactory))
	}
	if p.EvaluatorCommit != nil {
		cfgOpts = append(cfgOpts, evaluator.WithCommitProvider(p.EvaluatorCommit))
	}
	var metricStores []definition.MetricStore
	if p.MetricsURL != "" {
		metricStores = append(metricStores, definition.NewMetricStore(definition.VictoriaMetrics, p.MetricsURL))
	}

	for i, assembly := range assemblies {
		identity := p.Identity
		identity.ReferenceCommit = commit
		identity.SchedulerProfile = assembly.Description
		id := p.Scenario.Name + "-" + registryName(p.Schedulers[i])
		events := withSchedulerName(p.Scenario.Events, assembly.SchedulerName)
		scenario := assembly.newScenario(id, p.Iterations, generatorOf(events), identity)

		eval, err := evaluator.New(
			evaluator.WithConfig(
				consts.UserID, consts.KubeconfigPath, consts.EtcdPrefix, consts.EtcdURL,
				false, // disable externalMode
				consts.SlogLevel,
				cfgOpts...,
			),
			evaluator.WithMetricStores(metricStores...),
			scenario,
		)
		if err != nil {
			return fail(1, "%v", err)
		}
		start := time.Now()
		code := eval.Run(ctx)
		fmt.Fprintf(stderr, "run: %s took %s\n", assembly.Description, time.Since(start))
		if code != 0 {
			return code
		}
	}
	return 0
}

// registryName is the name a scheduler is known by in scenario IDs.
func registryName(name string) string { return strings.ToLower(name) }

func generatorOf(events []definition.Event) func(chan<- definition.Event) {
	return func(ch chan<- definition.Event) {
		for _, e := range events {
			ch <- e
		}
	}
}

// withSchedulerName returns events with every Pod and ReplicaSet's Pod template asking
// for schedulerName. The given events are left as they are, because the same input is
// run against every scheduler.
func withSchedulerName(events []definition.Event, schedulerName string) []definition.Event {
	out := make([]definition.Event, 0, len(events))
	for _, e := range events {
		obj := e.Object()
		switch o := obj.(type) {
		case *corev1.Pod:
			c := o.DeepCopy()
			c.Spec.SchedulerName = schedulerName
			obj = c
		case *appsv1.ReplicaSet:
			c := o.DeepCopy()
			c.Spec.Template.Spec.SchedulerName = schedulerName
			obj = c
		}
		out = append(out, definition.NewEvent(e.EventType(), obj, e.Interval()))
	}
	return out
}
