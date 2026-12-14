package alibabarandom

import (
	"fmt"

	"k8s.io/kubernetes/pkg/scheduler"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/tiebreak"
)

const Profile = "Random"

const Name = "alibaba-random"

func SchedulerOptions(schedulerName string, seed int64) (frameworkruntime.Registry, []scheduler.Option, error) {
	rule := tiebreak.ByRandom(seed)
	profile, err := fgd.GPUShareProfile(schedulerName, rule.RankPlugins())
	if err != nil {
		return nil, nil, fmt.Errorf("alibabarandom.SchedulerOptions: %w", err)
	}
	registry := fgd.GPUShareRegistry(chooseGPUs)
	for name, factory := range rule.Registry() {
		registry[name] = factory
	}
	return registry, append([]scheduler.Option{scheduler.WithProfiles(profile)}, rule.SchedulerOptions()...), nil
}

func chooseGPUs(node fragmentation.NodeState, req fragmentation.Request) ([]int, error) {
	var chosen []int
	for i, free := range node.GPUFreeMilli {
		if len(chosen) == req.GPUCount {
			break
		}
		if free >= req.MilliGPU {
			chosen = append(chosen, i)
		}
	}
	if len(chosen) < req.GPUCount {
		return nil, fgd.ErrDoesNotFit
	}
	return chosen, nil
}
