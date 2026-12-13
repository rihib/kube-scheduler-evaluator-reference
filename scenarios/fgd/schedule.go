package fgd

import (
	"context"
	"fmt"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"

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
// GpuSharePlugin and FGDScorePlugin, and the two rank scores of Options.RankTieBreak)
// for scheduler.WithFrameworkOutOfTreeRegistry.
// dist is shared by both: GPUShareName's Reserve step and FGDScoreName's Score step
// must choose the same GPU indexes for the same (node, request), which only holds if
// they consult the same arrival task distribution.
func Registry(dist fragmentation.Distribution, opts Options) frameworkruntime.Registry {
	pending := newPendingGPUAllocations()
	keys := newRankKeys(opts)
	return frameworkruntime.Registry{
		RankHighName: func(_ context.Context, _ apiruntime.Object, h framework.Handle) (framework.Plugin, error) {
			return newRankScorePlugin(RankHighName, h, keys, func(key int64) int64 { return key / rankDigitBase }), nil
		},
		RankLowName: func(_ context.Context, _ apiruntime.Object, h framework.Handle) (framework.Plugin, error) {
			return newRankScorePlugin(RankLowName, h, keys, func(key int64) int64 { return key % rankDigitBase }), nil
		},
		GPUShareName: func(_ context.Context, _ apiruntime.Object, h framework.Handle) (framework.Plugin, error) {
			return &gpuSharePlugin{handle: h, dist: dist, pending: pending}, nil
		},
		FGDScoreName: func(_ context.Context, _ apiruntime.Object, h framework.Handle) (framework.Plugin, error) {
			return &fgdScorePlugin{handle: h, dist: dist, pending: pending}, nil
		},
	}
}

func profile(schedulerName string, opts Options) (schedulerapi.KubeSchedulerProfile, error) {
	// kube-scheduler's fully-defaulted default profile (schedulerlatest.Default, the same
	// defaulting cmd/kube-scheduler applies to a KubeSchedulerConfiguration file —
	// including the typed PluginConfig.Args every in-tree plugin that needs one
	// requires, which scheduler.New does not fill in on its own).
	cfg, err := schedulerlatest.Default()
	if err != nil {
		return schedulerapi.KubeSchedulerProfile{}, fmt.Errorf("fgd.profile: failed to build kube-scheduler's default configuration: %w", err)
	}
	p := cfg.Profiles[0]
	p.SchedulerName = schedulerName
	p.Plugins.Filter.Enabled = append(p.Plugins.Filter.Enabled, schedulerapi.Plugin{Name: GPUShareName})
	p.Plugins.Reserve.Enabled = append(p.Plugins.Reserve.Enabled, schedulerapi.Plugin{Name: GPUShareName})
	p.Plugins.Score = schedulerapi.PluginSet{
		Disabled: []schedulerapi.Plugin{{Name: "*"}},
		Enabled:  []schedulerapi.Plugin{{Name: FGDScoreName, Weight: 1}},
	}
	// DefaultBinder is enabled via MultiPoint, so it must be named here to keep it out of
	// the expanded Bind list, or both binders would run (the first one to succeed wins,
	// silently leaving the other's work undone).
	p.Plugins.Bind = schedulerapi.PluginSet{
		Disabled: []schedulerapi.Plugin{{Name: names.DefaultBinder}},
		Enabled:  []schedulerapi.Plugin{{Name: GPUShareName}},
	}
	if opts.RankTieBreak || opts.NameTieBreak {
		p.Plugins.Score.Enabled = []schedulerapi.Plugin{
			{Name: FGDScoreName, Weight: fgdScoreWeight},
			{Name: RankHighName, Weight: rankHighWeight},
			{Name: RankLowName, Weight: rankLowWeight},
		}
	}
	return p, nil
}

// SchedulerOptions returns the registry and scheduler.Options that run FGD under
// kube-scheduler on schedulerName, for the registry and options of a
// definition.KubeSchedulerSpec.
func SchedulerOptions(schedulerName string, dist fragmentation.Distribution, opts Options) (frameworkruntime.Registry, []scheduler.Option, error) {
	p, err := profile(schedulerName, opts)
	if err != nil {
		return nil, nil, err
	}
	percentageOfNodesToScore := int32(100)
	options := []scheduler.Option{scheduler.WithProfiles(p)}
	if opts.NameTieBreak {
		options = append(options, scheduler.WithPercentageOfNodesToScore(&percentageOfNodesToScore))
	}
	return Registry(dist, opts), options, nil
}
