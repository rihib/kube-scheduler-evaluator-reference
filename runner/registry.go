package runner

import (
	"fmt"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
	"sort"
	"strings"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibababestfit"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibabadotprod"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibabagpuclustering"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibabagpupacking"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibabanameorder"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibabarandom"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/tetris"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/tiebreak"
	"github.com/pfnet/kube-scheduler-evaluator/cmd/evaluator"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	"k8s.io/kubernetes/pkg/scheduler"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
)

// Assembly is one scheduler, ready to be run against one scenario.
type Assembly struct {
	// Description identifies the scheduler in each record's header.
	Description string
	// SchedulerName is the name every Pod of the scenario asks for. A scheduler that
	// runs as a kube-scheduler profile only sees the Pods that ask for its profile's
	// name.
	SchedulerName string

	runsExternally bool

	newScenario func(id string, iterations int, generator func(chan<- definition.Event), identity definition.RunIdentity, opts ...definition.ScenarioOption) definition.Scenario
}

// Builder assembles a scheduler for a scenario. It receives the scenario's events
// because a scheduler may be configured from the input it will face (FGD's
// distribution of arriving tasks), and the adapters the run is given because a scheduler
// may choose devices with them.
type Builder func(events []definition.Event, adapters []adapter.Adapter) (Assembly, error)

// Registry maps a scheduler's name to how it is assembled.
type Registry map[string]Builder

// DefaultRegistry returns the schedulers every experiment can choose from: "fgd",
// "tetris", and "default" (kube-scheduler's own default profile).
func DefaultRegistry() Registry {
	return Registry{
		"fgd": FGD(fgd.Options{}),
		"tetris": func(_ []definition.Event, adapters []adapter.Adapter) (Assembly, error) {
			return Custom("Tetris", "tetris", tetris.New(adapters...)), nil
		},
		"default": func([]definition.Event, []adapter.Adapter) (Assembly, error) {
			return KubeScheduler("kube-scheduler default profile", "default-scheduler", nil), nil
		},
	}
}

// Arrivals chooses which of an input's Pods FGD's arrival task distribution (the share of
// each kind of request among the arriving Pods, which weights how FGD measures
// fragmentation) is built from.
type Arrivals func(events []definition.Event) ([]fragmentation.Request, error)

// FGD assembles FGD, matched to the public implementation at the points options
// names, with its distribution built from every Pod of the input.
func FGD(options fgd.Options) Builder {
	return FGDWithArrivals(options, fgd.RequestsFromEvents)
}

// FGDWithArrivals assembles FGD like FGD, with its distribution built from the Pods
// arrivals picks out of the input.
func FGDWithArrivals(options fgd.Options, arrivals Arrivals) Builder {
	return func(events []definition.Event, _ []adapter.Adapter) (Assembly, error) {
		requests, err := arrivals(events)
		if err != nil {
			return Assembly{}, err
		}
		const name = "fgd"
		registry, opts, err := fgd.SchedulerOptions(name, fragmentation.BuildDistribution(requests), options)
		if err != nil {
			return Assembly{}, err
		}
		return KubeScheduler("FGD", name, registry, opts...), nil
	}
}

// AlibabaNameOrder assembles the name-order scheduler. It is not in DefaultRegistry: it
// only runs an input in Alibaba's shape (package alibabanameorder).
func AlibabaNameOrder() Builder {
	return func([]definition.Event, []adapter.Adapter) (Assembly, error) {
		registry, opts, err := alibabanameorder.SchedulerOptions(alibabanameorder.Name)
		if err != nil {
			return Assembly{}, err
		}
		return KubeScheduler(alibabanameorder.Profile, alibabanameorder.Name, registry, opts...), nil
	}
}

// AlibabaRandom assembles the Random scheduler, which draws from random numbers
// seeded with seed. Like AlibabaNameOrder, it only runs an input in Alibaba's shape and is
// not in DefaultRegistry (package alibabarandom).
func AlibabaRandom(seed int64) Builder {
	return func([]definition.Event, []adapter.Adapter) (Assembly, error) {
		registry, opts, err := alibabarandom.SchedulerOptions(alibabarandom.Name, seed)
		if err != nil {
			return Assembly{}, err
		}
		return KubeScheduler(alibabarandom.Profile, alibabarandom.Name, registry, opts...), nil
	}
}

// AlibabaBestFit assembles BestFit, which breaks ties by node name. Like AlibabaNameOrder,
// it only runs an input in Alibaba's shape and is not in DefaultRegistry (package
// alibababestfit).
func AlibabaBestFit() Builder {
	return alibabaBestFit(alibababestfit.Name, alibababestfit.Profile, tiebreak.ByName())
}

// AlibabaBestFitRandomTieBreak assembles BestFit, which breaks ties at random with random
// numbers seeded with seed.
func AlibabaBestFitRandomTieBreak(seed int64) Builder {
	return alibabaBestFit(alibababestfit.NameRandomTieBreak, alibababestfit.ProfileRandomTieBreak, tiebreak.ByRandom(seed))
}

func alibabaBestFit(name, profile string, rule tiebreak.Rule) Builder {
	return alibabaScorer(name, profile, rule, alibababestfit.SchedulerOptions)
}

// AlibabaDotProd assembles DotProd, which breaks ties by node name. Like AlibabaBestFit, it
// only runs an input in Alibaba's shape and is not in DefaultRegistry (package
// alibabadotprod).
func AlibabaDotProd() Builder {
	return alibabaDotProd(alibabadotprod.Name, alibabadotprod.Profile, tiebreak.ByName())
}

// AlibabaDotProdRandomTieBreak assembles DotProd, which breaks ties at random with random
// numbers seeded with seed.
func AlibabaDotProdRandomTieBreak(seed int64) Builder {
	return alibabaDotProd(alibabadotprod.NameRandomTieBreak, alibabadotprod.ProfileRandomTieBreak, tiebreak.ByRandom(seed))
}

func alibabaDotProd(name, profile string, rule tiebreak.Rule) Builder {
	return alibabaScorer(name, profile, rule, alibabadotprod.SchedulerOptions)
}

func alibabaScorer(name, profile string, rule tiebreak.Rule, schedulerOptions func(string, tiebreak.Rule) (frameworkruntime.Registry, []scheduler.Option, error)) Builder {
	return func([]definition.Event, []adapter.Adapter) (Assembly, error) {
		registry, opts, err := schedulerOptions(name, rule)
		if err != nil {
			return Assembly{}, err
		}
		return KubeScheduler(profile, name, registry, opts...), nil
	}
}

// AlibabaGpuPacking assembles GpuPacking, which breaks ties by node name. Like
// AlibabaBestFit, it only runs an input in Alibaba's shape and is not in DefaultRegistry
// (package alibabagpupacking).
func AlibabaGpuPacking() Builder {
	return alibabaScorer(alibabagpupacking.Name, alibabagpupacking.Profile, tiebreak.ByName(), alibabagpupacking.SchedulerOptions)
}

// AlibabaGpuPackingRandomTieBreak assembles GpuPacking, which breaks ties at random with
// random numbers seeded with seed.
func AlibabaGpuPackingRandomTieBreak(seed int64) Builder {
	return alibabaScorer(alibabagpupacking.NameRandomTieBreak, alibabagpupacking.ProfileRandomTieBreak, tiebreak.ByRandom(seed), alibabagpupacking.SchedulerOptions)
}

// AlibabaGpuClustering assembles GpuClustering, which breaks ties by node name. Like
// AlibabaBestFit, it only runs an input in Alibaba's shape and is not in DefaultRegistry
// (package alibabagpuclustering).
func AlibabaGpuClustering() Builder {
	return alibabaScorer(alibabagpuclustering.Name, alibabagpuclustering.Profile, tiebreak.ByName(), alibabagpuclustering.SchedulerOptions)
}

// AlibabaGpuClusteringRandomTieBreak assembles GpuClustering, which breaks ties at random
// with random numbers seeded with seed.
func AlibabaGpuClusteringRandomTieBreak(seed int64) Builder {
	return alibabaScorer(alibabagpuclustering.NameRandomTieBreak, alibabagpuclustering.ProfileRandomTieBreak, tiebreak.ByRandom(seed), alibabagpuclustering.SchedulerOptions)
}

// KubeScheduler assembles a scheduler that runs inside kube-scheduler with registry's
// out-of-tree plugins and opts.
func KubeScheduler(description, schedulerName string, registry frameworkruntime.Registry, opts ...scheduler.Option) Assembly {
	return Assembly{
		Description:    description,
		SchedulerName:  schedulerName,
		runsExternally: len(registry) == 0,
		newScenario: func(id string, iterations int, generator func(chan<- definition.Event), identity definition.RunIdentity, scenarioOpts ...definition.ScenarioOption) definition.Scenario {
			spec := definition.KubeSchedulerSpec{Registry: registry, Options: opts}
			return evaluator.WithScenario(id, iterations, generator, identity, spec, scenarioOpts...)
		},
	}
}

// Custom assembles a scheduler that is not kube-scheduler. newScheduler is called at
// the start of every run.
func Custom(description, schedulerName string, newScheduler func() (definition.Scheduler, error)) Assembly {
	return Assembly{
		Description:   description,
		SchedulerName: schedulerName,
		newScenario: func(id string, iterations int, generator func(chan<- definition.Event), identity definition.RunIdentity, scenarioOpts ...definition.ScenarioOption) definition.Scenario {
			spec := definition.CustomSchedulerSpec{New: newScheduler}
			return evaluator.WithScenario(id, iterations, generator, identity, spec, scenarioOpts...)
		},
	}
}

func (r Registry) lookup(name string) (string, Builder, error) {
	key := strings.ToLower(name)
	if b, ok := r[key]; ok {
		return key, b, nil
	}
	return "", nil, fmt.Errorf("unknown scheduler %q (known: %s)", name, strings.Join(r.names(), ", "))
}

func (r Registry) names() []string {
	names := make([]string, 0, len(r))
	for n := range r {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}
