package alibababestfit

import (
	"fmt"

	"k8s.io/kubernetes/pkg/scheduler"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/tiebreak"
)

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

const (
	Profile = "BestFit"
	Name    = "bestfit"

	ProfileRandomTieBreak = "BestFitRandomTieBreak"
	NameRandomTieBreak    = "bestfit-random-tie-break"

	scoreName = "BestFitScore"
)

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
