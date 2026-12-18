// Package alibababestfit is BestFit: it gives the highest score to the node that would have
// the least CPU and GPU share left after the Pod, the weighted sum of the two left over
// the sizes of the largest node the Alibaba trace has (128 cores, 8 GPUs), and chooses the
// GPUs of a shared-GPU Pod like the public FGD implementation's -gpusel best does.
//
// It reads GPUs from Alibaba's annotations, so it only runs an input in Alibaba's shape,
// and is not one of the schedulers every experiment can choose from.
package alibababestfit

import (
	"fmt"

	"k8s.io/kubernetes/pkg/scheduler"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/tiebreak"
)

// Profile and Name are how a record's header names BestFit and how an experiment
// chooses it; the ones with RandomTieBreak are BestFit that breaks ties at random.
const (
	Profile = "BestFit"
	Name    = "bestfit"

	ProfileRandomTieBreak = "BestFitRandomTieBreak"
	NameRandomTieBreak    = "bestfit-random-tie-break"

	scoreName = "BestFitScore"
)

// SchedulerOptions returns the registry and scheduler.Options that run BestFit under
// kube-scheduler on schedulerName, breaking ties of the score by rule.
func SchedulerOptions(schedulerName string, rule tiebreak.Rule) (frameworkruntime.Registry, []scheduler.Option, error) {
	profile, err := fgd.GPUShareProfile(schedulerName, rule.ScorePlugins(scoreName))
	if err != nil {
		return nil, nil, fmt.Errorf("alibababestfit.SchedulerOptions: %w", err)
	}
	registry := fgd.GPUShareRegistryWithScorer(fgd.LeastFreeGPUs, fgd.NodeScorer{Name: scoreName, Score: score, Normalize: normalize})
	for name, factory := range rule.Registry() {
		registry[name] = factory
	}
	return registry, append([]scheduler.Option{scheduler.WithProfiles(profile)}, rule.SchedulerOptions()...), nil
}

const (
	maxScore = 100

	maxSpecCPU = 128000
	maxSpecGPU = 8000
	weight     = 0.5
)

func score(node fragmentation.NodeState, req fragmentation.Request) (int64, error) {
	var gpuFree int64
	for _, free := range node.GPUFreeMilli {
		gpuFree += free
	}
	gpuRequested := req.MilliGPU * int64(req.GPUCount)
	if node.MilliCPUFree < req.MilliCPU || gpuFree < gpuRequested {
		return 0, fmt.Errorf("alibababestfit: %w", fgd.ErrDoesNotFit)
	}

	var sum float64
	sum += float64(node.MilliCPUFree-req.MilliCPU) / maxSpecCPU * weight
	sum += float64(gpuFree-gpuRequested) / maxSpecGPU * weight
	return int64((1.0 - sum) * maxScore), nil
}

func normalize(scores []int64) {
	highest, lowest := scores[0], scores[0]
	for _, s := range scores {
		highest = max(highest, s)
		lowest = min(lowest, s)
	}
	oldRange := highest - lowest
	for i, s := range scores {
		if oldRange == 0 {
			scores[i] = 0
		} else {
			scores[i] = (s - lowest) * maxScore / oldRange
		}
	}
}
