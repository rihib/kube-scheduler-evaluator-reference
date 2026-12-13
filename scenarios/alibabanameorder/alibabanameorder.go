// Package alibabanameorder is the scheduler that scores no node above another, so the node with
// the smallest name among the nodes that fit a Pod is chosen. It is the scheduler the
// public FGD implementation (hkust-adsl/kubernetes-scheduler-simulator) runs when no
// score plugin is given, and it chooses GPUs the way that implementation's default
// (best) does.
//
// It reads how many GPUs a node has and how much of each is free from Alibaba's
// annotations (package fgd's GPU-sharing plugin does), so it only runs an input in
// Alibaba's shape.
package alibabanameorder

import (
	"fmt"

	"k8s.io/kubernetes/pkg/scheduler"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/tiebreak"
)

// Profile is how a record's header names this scheduler.
const Profile = "NameOrder"

// Name is what an experiment chooses this scheduler by.
const Name = "alibaba-name-order"

// SchedulerOptions returns the registry and scheduler.Options that run the name-order
// scheduler under kube-scheduler on schedulerName. Because it only runs an input in
// Alibaba's shape, it is not one of the schedulers every experiment can choose from
// (runner.DefaultRegistry).
func SchedulerOptions(schedulerName string) (frameworkruntime.Registry, []scheduler.Option, error) {
	rule := tiebreak.ByName()
	profile, err := fgd.GPUShareProfile(schedulerName, rule.RankPlugins())
	if err != nil {
		return nil, nil, fmt.Errorf("alibabanameorder.SchedulerOptions: %w", err)
	}
	registry := fgd.GPUShareRegistry(chooseGPUs)
	for name, factory := range rule.Registry() {
		registry[name] = factory
	}
	return registry, append([]scheduler.Option{scheduler.WithProfiles(profile)}, rule.SchedulerOptions()...), nil
}

func chooseGPUs(node fragmentation.NodeState, req fragmentation.Request) ([]int, error) {
	if req.GPUCount == 1 && req.MilliGPU < alibaba.GPUMilli {
		best := -1
		for i, free := range node.GPUFreeMilli {
			if free >= req.MilliGPU && (best == -1 || free < node.GPUFreeMilli[best]) {
				best = i
			}
		}
		if best == -1 {
			return nil, fgd.ErrDoesNotFit
		}
		return []int{best}, nil
	}
	var chosen []int
	for i, free := range node.GPUFreeMilli {
		if len(chosen) == req.GPUCount {
			break
		}
		if free == alibaba.GPUMilli {
			chosen = append(chosen, i)
		}
	}
	if len(chosen) < req.GPUCount {
		return nil, fgd.ErrDoesNotFit
	}
	return chosen, nil
}
