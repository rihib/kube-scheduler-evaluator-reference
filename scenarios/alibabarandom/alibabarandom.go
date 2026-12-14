// Package alibabarandom is the Random scheduler: it gives the highest score to one node
// drawn uniformly from the nodes that fit a Pod, and chooses the GPU of a shared-GPU Pod
// at random among the GPUs it fits (the original simulator's -gpusel random). The seed
// decides the result.
//
// It reads GPUs from Alibaba's annotations, so it only runs an input in Alibaba's shape,
// and is not one of the schedulers every experiment can choose from.
package alibabarandom

import (
	"fmt"
	"math/rand"
	"sync"

	"k8s.io/kubernetes/pkg/scheduler"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/tiebreak"
)

// Profile is how a record's header names this scheduler.
const Profile = "Random"

// Name is what an experiment chooses this scheduler by.
const Name = "alibaba-random"

// SchedulerOptions returns the registry and scheduler.Options that run Random under
// kube-scheduler on schedulerName, drawing from random numbers initialized once from seed.
func SchedulerOptions(schedulerName string, seed int64) (frameworkruntime.Registry, []scheduler.Option, error) {
	rule := tiebreak.ByRandom(seed)
	profile, err := fgd.GPUShareProfile(schedulerName, rule.RankPlugins())
	if err != nil {
		return nil, nil, fmt.Errorf("alibabarandom.SchedulerOptions: %w", err)
	}
	chooser := &gpuChooser{rng: rand.New(rand.NewSource(seed))}
	registry := fgd.GPUShareRegistry(chooser.choose)
	for name, factory := range rule.Registry() {
		registry[name] = factory
	}
	return registry, append([]scheduler.Option{scheduler.WithProfiles(profile)}, rule.SchedulerOptions()...), nil
}

type gpuChooser struct {
	mu  sync.Mutex
	rng *rand.Rand
}

func (c *gpuChooser) choose(node fragmentation.NodeState, req fragmentation.Request) ([]int, error) {
	if req.GPUCount == 1 && req.MilliGPU < alibaba.GPUMilli {
		var fitting []int
		for i, free := range node.GPUFreeMilli {
			if free >= req.MilliGPU {
				fitting = append(fitting, i)
			}
		}
		if len(fitting) == 0 {
			return nil, fgd.ErrDoesNotFit
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		return []int{fitting[c.rng.Intn(len(fitting))]}, nil
	}
	return fgd.FirstIdleGPUs(node, req.GPUCount)
}
