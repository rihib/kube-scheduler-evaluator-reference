package fgd

import (
	"context"
	"fmt"

	apiruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/kubernetes/pkg/scheduler"
	schedulerapi "k8s.io/kubernetes/pkg/scheduler/apis/config"
	schedulerlatest "k8s.io/kubernetes/pkg/scheduler/apis/config/latest"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/names"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
)

// GPUShareName and FGDScoreName are this port's out-of-tree plugin names, registered
// by Registry and referenced by Plugins' PluginSets.
const (
	GPUShareName = "GPUShare"
	FGDScoreName = "FGDScore"
)

// Registry registers this port's two out-of-tree plugins (public FGD implementation's
// GpuSharePlugin and FGDScorePlugin) for scheduler.WithFrameworkOutOfTreeRegistry.
// dist is shared by both: GPUShareName's Reserve step and FGDScoreName's Score step
// must choose the same GPU indexes for the same (node, request) (units/U05.md "移植が
// 正しいか"), which only holds if they consult the same arrival task distribution.
func Registry(dist Distribution) frameworkruntime.Registry {
	// Shared by both plugin instances this profile creates (round1 レビューの
	// correctness Must): GPUShareName's Reserve/Unreserve/PostBind and
	// FGDScoreName's Score must all see the same GPU choices that are pending (made
	// by Reserve but not yet visible on a Pod's own annotations), or one of them
	// could compute a Node's free GPU share as if a pending choice did not exist.
	pending := newPendingGPUAllocations()
	return frameworkruntime.Registry{
		GPUShareName: func(_ context.Context, _ apiruntime.Object, h framework.Handle) (framework.Plugin, error) {
			return &gpuSharePlugin{handle: h, dist: dist, pending: pending}, nil
		},
		FGDScoreName: func(_ context.Context, _ apiruntime.Object, h framework.Handle) (framework.Plugin, error) {
			return &fgdScorePlugin{handle: h, dist: dist, pending: pending}, nil
		},
	}
}

// profile builds the KubeSchedulerProfile this port runs with (decisions.md "Score は
// FGD だけを有効にする。既定の Filter（CPU とメモリ）は残す"): kube-scheduler's own
// fully-defaulted default profile (schedulerlatest.Default, the same defaulting
// cmd/kube-scheduler applies to a KubeSchedulerConfiguration file — including the
// typed PluginConfig.Args every in-tree plugin that needs one requires, which
// scheduler.New does not fill in on its own), with GPUShareName added at Filter and
// Reserve (so GPU-sharing fit-checking and bookkeeping runs alongside the default
// Filters, instead of replacing them) and Score replaced by FGDScoreName alone (every
// in-tree Score contribution is disabled with the "*" wildcard, then FGDScoreName is
// enabled).
func profile(schedulerName string) (schedulerapi.KubeSchedulerProfile, error) {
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
	// gpuSharePlugin.Bind replaces DefaultBinder (its doc comment): DefaultBinder is
	// enabled via MultiPoint, so it must be named here to keep it out of the expanded
	// Bind list, or both binders would run (the first one to succeed wins, silently
	// leaving the other's work undone).
	p.Plugins.Bind = schedulerapi.PluginSet{
		Disabled: []schedulerapi.Plugin{{Name: names.DefaultBinder}},
		Enabled:  []schedulerapi.Plugin{{Name: GPUShareName}},
	}
	// GPUShareName's PostBind clears pendingGPUAllocations' entry for a Pod once its
	// GPU choice is visible on its own annotation (gpuIndexesStateKey's doc comment);
	// PostBind plugins are purely informational, so adding this alongside whatever
	// MultiPoint already enables cannot conflict the way Bind would.
	p.Plugins.PostBind.Enabled = append(p.Plugins.PostBind.Enabled, schedulerapi.Plugin{Name: GPUShareName})
	return p, nil
}

// SchedulerOptions returns the registry and scheduler.Options that run FGD under
// kube-scheduler on schedulerName (Implementation Decisions "FGD の移植"), for
// definition.NewScenario's registry and opts parameters (units/U04.md
// KubeSchedulerSpec).
func SchedulerOptions(schedulerName string, dist Distribution) (frameworkruntime.Registry, []scheduler.Option, error) {
	p, err := profile(schedulerName)
	if err != nil {
		return nil, nil, err
	}
	return Registry(dist), []scheduler.Option{scheduler.WithProfiles(p)}, nil
}
