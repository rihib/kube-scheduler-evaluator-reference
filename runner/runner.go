// Package runner runs one experiment's scenario through kube-scheduler-evaluator once
// for each scheduler an experimenter names, in the order named.
package runner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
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

	// Identity carries the experiment's part of each record's header (the input's
	// identifier, the seed and the key-values); Run fills in the reference commit and
	// the scheduler's description.
	Identity definition.RunIdentity
	// Adapters are the adapters every run of the experiment is given: zero or more, one
	// for each kind of thing the experiment's nodes and Pods carry beyond what
	// Kubernetes counts. A scheduler that chooses devices itself gets them too.
	Adapters []adapter.Adapter
	// ExtraSchedulers are schedulers only this experiment offers, chosen by name beside
	// the common ones in DefaultRegistry. A name the common ones already have, or one with
	// capitals, is refused.
	ExtraSchedulers Registry

	// External runs against a real cluster's kube-scheduler (external execution mode)
	// instead of one inside the evaluator.
	External bool

	// ConfiguredSchedulers are common schedulers an experiment assembles itself, each
	// replacing the common one of the same name (FGD matched to the public
	// implementation, for example). A name that is not a common scheduler's, or one with
	// capitals, is refused.
	ConfiguredSchedulers Registry

	// UnschedulablePolicy is what every run does with a Pod no node can hold: keep it
	// waiting (the zero value) or reject it.
	UnschedulablePolicy definition.UnschedulablePolicy

	// SchedulerLogVerbosity is the klog verbosity of the kube-scheduler during Run. Zero
	// leaves it as it is. klog's setting is process-wide, so Runs that set it must not
	// overlap.
	SchedulerLogVerbosity int

	// MetricsURL is where metrics are sent. Empty means no metrics are sent.
	MetricsURL string

	// RecordWriterFactory and ReferenceCommit replace where records are written and
	// how the reference repository's commit is found; nil selects the real ones.
	RecordWriterFactory evaluator.RecordWriterFactory
	ReferenceCommit     func() (string, error)
	// EvaluatorVersion replaces how the evaluator finds its own version (a commit or a
	// tag's name); nil selects the real one. A test binary of this package carries no
	// module information to find it from.
	EvaluatorVersion func() (string, error)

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
// returns the process exit code. Nothing runs if any scheduler is unknown, p.External is
// set and a scheduler is not a kube-scheduler without added plugins, p.Iterations is
// below 1, p.MetricsURL is not an absolute URL, or the reference commit cannot be
// found.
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
	if p.SchedulerLogVerbosity < 0 {
		return fail(2, "scheduler log verbosity must be 0 or greater, got %d", p.SchedulerLogVerbosity)
	}
	selected, code, err := p.selectSchedulers()
	if err != nil {
		return fail(code, "%v", err)
	}
	metricStores, err := metricStoresFor(p.MetricsURL)
	if err != nil {
		return fail(2, "%v", err)
	}
	commitProvider := p.ReferenceCommit
	if commitProvider == nil {
		commitProvider = ReferenceCommit
	}
	commit, err := commitProvider()
	if err != nil {
		return fail(1, "failed to get reference commit: %v", err)
	}

	if p.SchedulerLogVerbosity != 0 {
		restore, err := setSchedulerLogVerbosity(p.SchedulerLogVerbosity)
		if err != nil {
			return fail(1, "%v", err)
		}
		defer restore()
	}

	// evaluator.WithRecordWriterFactory takes priority over WithRecordOutputDir, so
	// WithRecordOutputDir can always be set and only overridden by a test's Fake.
	cfgOpts := []evaluator.ConfigOption{evaluator.WithRecordOutputDir(p.OutDir)}
	if p.RecordWriterFactory != nil {
		cfgOpts = append(cfgOpts, evaluator.WithRecordWriterFactory(p.RecordWriterFactory))
	}
	if p.EvaluatorVersion != nil {
		cfgOpts = append(cfgOpts, evaluator.WithVersionProvider(p.EvaluatorVersion))
	}

	for _, sel := range selected {
		identity := p.Identity
		identity.CallerCommit = commit
		identity.SchedulerProfile = sel.assembly.Description
		events := withSchedulerName(p.Scenario.Events, sel.assembly.SchedulerName)
		scenario := sel.assembly.newScenario(p.Scenario.Name+"-"+sel.name, p.Iterations, generatorOf(events), identity,
			definition.WithAdapters(adapter.ForEvaluator(p.Adapters)...), definition.WithUnschedulablePolicy(p.UnschedulablePolicy))

		start := time.Now()
		code, err := runOne(ctx, scenario, p.External, cfgOpts, metricStores)
		if err != nil {
			return fail(1, "%v", err)
		}
		fmt.Fprintf(stderr, "run: %s took %s\n", sel.assembly.Description, time.Since(start))
		if code != 0 {
			return code
		}
	}
	return 0
}

type selectedScheduler struct {
	name     string
	assembly Assembly
}

func (p Params) selectSchedulers() (selected []selectedScheduler, code int, err error) {
	if len(p.Schedulers) == 0 {
		return nil, 2, errors.New("no scheduler was named")
	}
	registry := DefaultRegistry()
	var notCommon []string
	for name, build := range p.ConfiguredSchedulers {
		if _, common := registry[name]; !common {
			notCommon = append(notCommon, fmt.Sprintf("%q", name))
			continue
		}
		registry[name] = build
	}
	if len(notCommon) > 0 {
		sort.Strings(notCommon)
		return nil, 2, fmt.Errorf("configured schedulers that are not common: %s (known: %s)", strings.Join(notCommon, ", "), strings.Join(registry.names(), ", "))
	}
	for name, build := range p.ExtraSchedulers {
		if name != strings.ToLower(name) {
			return nil, 2, fmt.Errorf("the added scheduler %q cannot be chosen: names must be lower-case", name)
		}
		if _, taken := registry[name]; taken {
			return nil, 2, fmt.Errorf("the added scheduler %q has the name of a common scheduler", name)
		}
		registry[name] = build
	}
	for _, typed := range p.Schedulers {
		name, build, err := registry.lookup(typed)
		if err != nil {
			return nil, 2, err
		}
		assembly, err := build(p.Scenario.Events, p.Adapters)
		if err != nil {
			return nil, 1, err
		}
		selected = append(selected, selectedScheduler{name: name, assembly: assembly})
	}
	if p.External {
		var refused []string
		for _, sel := range selected {
			if !sel.assembly.runsExternally {
				refused = append(refused, sel.name)
			}
		}
		if len(refused) > 0 {
			return nil, 2, fmt.Errorf("external mode cannot run these schedulers, which are not a kube-scheduler without added plugins: %s", strings.Join(refused, ", "))
		}
	}
	return selected, 0, nil
}

// The evaluator panics on a URL without a scheme or host, so it is checked here.
func metricStoresFor(rawURL string) ([]definition.MetricStore, error) {
	if rawURL == "" {
		return nil, nil
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("--metrics-url must be an absolute URL such as http://localhost:8428, got %q", rawURL)
	}
	return []definition.MetricStore{definition.NewMetricStore(definition.VictoriaMetrics, rawURL)}, nil
}

func runOne(ctx context.Context, scenario definition.Scenario, externalMode bool, cfgOpts []evaluator.ConfigOption, metricStores []definition.MetricStore) (int, error) {
	eval, err := evaluator.New(
		evaluator.WithConfig(
			consts.UserID, consts.KubeconfigPath, consts.EtcdPrefix, consts.EtcdURL,
			externalMode,
			consts.SlogLevel,
			cfgOpts...,
		),
		evaluator.WithMetricStores(metricStores...),
		scenario,
	)
	if err != nil {
		return 0, err
	}
	return eval.Run(ctx), nil
}

func generatorOf(events []definition.Event) func(chan<- definition.Event) {
	return func(ch chan<- definition.Event) {
		for _, e := range events {
			ch <- e
		}
	}
}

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
