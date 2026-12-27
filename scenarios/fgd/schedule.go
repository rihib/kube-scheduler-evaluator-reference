package fgd

import (
	"context"
	"fmt"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/tiebreak"

	apiruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/kubernetes/pkg/scheduler"
	schedulerapi "k8s.io/kubernetes/pkg/scheduler/apis/config"
	schedulerlatest "k8s.io/kubernetes/pkg/scheduler/apis/config/latest"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/names"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
)

const (
	GPUShareName = "GPUShare"
	FGDScoreName = "FGDScore"
)

// Registry registers this port's out-of-tree plugins (public FGD implementation's
// GpuSharePlugin and FGDScorePlugin, and the rank scores of Options.TieBreak)
// for scheduler.WithFrameworkOutOfTreeRegistry.
// dist is shared by both: GPUShareName's Reserve step and FGDScoreName's Score step
// must choose the same GPU indexes for the same (node, request), which only holds if
// they consult the same arrival task distribution.
func Registry(dist fragmentation.Distribution, opts Options) frameworkruntime.Registry {
	pending := newPendingGPUAllocations()
	registry := gpuShareRegistry(func(node fragmentation.NodeState, req fragmentation.Request) ([]int, error) {
		_, gpuIndexes, err := ScoreAndGPUIndexes(node, req, dist)
		return gpuIndexes, err
	}, pending)
	registry[FGDScoreName] = func(_ context.Context, _ apiruntime.Object, h framework.Handle) (framework.Plugin, error) {
		return &fgdScorePlugin{handle: h, dist: dist, pending: pending}, nil
	}
	for name, factory := range opts.TieBreak.Registry() {
		registry[name] = factory
	}
	return registry
}

// GPUShareRegistry registers GPUShareName alone, choosing the GPUs of a request with choose.
func GPUShareRegistry(choose GPUChooser) frameworkruntime.Registry {
	return gpuShareRegistry(choose, newPendingGPUAllocations())
}

// NodeScorer is the score plugin of a scheduler that scores a node from that node's
// state and the Pod's request alone. Score returns ErrDoesNotFit for a request the node
// cannot hold.
type NodeScorer struct {
	Name  string
	Score func(node fragmentation.NodeState, req fragmentation.Request) (int64, error)
	// Normalize, if set, rewrites the scores of all the nodes that fit a Pod in place,
	// once they are scored.
	Normalize func(scores []int64)
}

// GPUShareRegistryWithScorer registers GPUShareName, choosing the GPUs of a request with
// choose, and scorer's plugin, which reads the GPUs GPUShareName has handed out but not
// yet bound the same way GPUShareName does.
func GPUShareRegistryWithScorer(choose GPUChooser, scorer NodeScorer) frameworkruntime.Registry {
	pending := newPendingGPUAllocations()
	registry := gpuShareRegistry(choose, pending)
	registry[scorer.Name] = func(_ context.Context, _ apiruntime.Object, h framework.Handle) (framework.Plugin, error) {
		return &nodeScorePlugin{handle: h, scorer: scorer, pending: pending}, nil
	}
	return registry
}

// ScorerSchedulerOptions returns the registry and scheduler.Options that run a scheduler
// whose only score plugin is scorer's, under kube-scheduler on schedulerName, with the
// GPUs of a request chosen by choose and ties of the score broken by rule.
func ScorerSchedulerOptions(schedulerName string, choose GPUChooser, scorer NodeScorer, rule tiebreak.Rule) (frameworkruntime.Registry, []scheduler.Option, error) {
	profile, err := GPUShareProfile(schedulerName, rule.ScorePlugins(scorer.Name))
	if err != nil {
		return nil, nil, fmt.Errorf("fgd.ScorerSchedulerOptions: %w", err)
	}
	registry := GPUShareRegistryWithScorer(choose, scorer)
	for name, factory := range rule.Registry() {
		registry[name] = factory
	}
	return registry, append([]scheduler.Option{scheduler.WithProfiles(profile)}, rule.SchedulerOptions()...), nil
}

func gpuShareRegistry(choose GPUChooser, pending *pendingGPUAllocations) frameworkruntime.Registry {
	return frameworkruntime.Registry{
		GPUShareName: func(_ context.Context, _ apiruntime.Object, h framework.Handle) (framework.Plugin, error) {
			return &gpuSharePlugin{handle: h, choose: choose, pending: pending}, nil
		},
	}
}

// GPUShareProfile is kube-scheduler's default profile on schedulerName with GPUShareName
// added, the score plugins replaced by score, and preemption turned off: no Pod is
// evicted for another, whatever their priorities.
func GPUShareProfile(schedulerName string, score []schedulerapi.Plugin) (schedulerapi.KubeSchedulerProfile, error) {
	// kube-scheduler's fully-defaulted default profile (schedulerlatest.Default, the same
	// defaulting cmd/kube-scheduler applies to a KubeSchedulerConfiguration file —
	// including the typed PluginConfig.Args every in-tree plugin that needs one
	// requires, which scheduler.New does not fill in on its own).
	cfg, err := schedulerlatest.Default()
	if err != nil {
		return schedulerapi.KubeSchedulerProfile{}, fmt.Errorf("fgd.GPUShareProfile: failed to build kube-scheduler's default configuration: %w", err)
	}
	p := cfg.Profiles[0]
	p.SchedulerName = schedulerName
	p.Plugins.Filter.Enabled = append(p.Plugins.Filter.Enabled, schedulerapi.Plugin{Name: GPUShareName})
	p.Plugins.Reserve.Enabled = append(p.Plugins.Reserve.Enabled, schedulerapi.Plugin{Name: GPUShareName})
	p.Plugins.PostFilter = schedulerapi.PluginSet{
		Disabled: []schedulerapi.Plugin{{Name: names.DefaultPreemption}},
	}
	p.Plugins.Score = schedulerapi.PluginSet{
		Disabled: []schedulerapi.Plugin{{Name: "*"}},
		Enabled:  score,
	}
	// DefaultBinder is enabled via MultiPoint, so it must be named here to keep it out of
	// the expanded Bind list, or both binders would run (the first one to succeed wins,
	// silently leaving the other's work undone).
	p.Plugins.Bind = schedulerapi.PluginSet{
		Disabled: []schedulerapi.Plugin{{Name: names.DefaultBinder}},
		Enabled:  []schedulerapi.Plugin{{Name: GPUShareName}},
	}
	return p, nil
}

// SchedulerOptions returns the registry and scheduler.Options that run FGD under
// kube-scheduler on schedulerName, for the registry and options of a
// definition.KubeSchedulerSpec.
func SchedulerOptions(schedulerName string, dist fragmentation.Distribution, opts Options) (frameworkruntime.Registry, []scheduler.Option, error) {
	p, err := GPUShareProfile(schedulerName, opts.TieBreak.ScorePlugins(FGDScoreName))
	if err != nil {
		return nil, nil, err
	}
	return Registry(dist, opts), append([]scheduler.Option{scheduler.WithProfiles(p)}, opts.TieBreak.SchedulerOptions()...), nil
}
