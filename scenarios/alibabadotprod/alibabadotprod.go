package alibabadotprod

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
)

func score(node fragmentation.NodeState, req fragmentation.Request) (int64, error) {
	if node.MilliCPUFree < req.MilliCPU {
		return 0, nil
	}

	var gpuFree int64
	for _, free := range node.GPUFreeMilli {
		gpuFree += free
	}
	gpuRequested := req.MilliGPU * int64(req.GPUCount)

	nodeCPU := float64(node.MilliCPUFree) / maxSpecCPU
	nodeGPU := float64(gpuFree) / maxSpecGPU
	podCPU := float64(req.MilliCPU) / maxSpecCPU
	podGPU := float64(gpuRequested) / maxSpecGPU

	var dotProduct float64
	dotProduct += nodeCPU * podCPU
	dotProduct += nodeGPU * podGPU
	dotProduct /= 2
	return int64(maxScore * (1 - dotProduct)), nil
}

const (
	Profile = "DotProd"
	Name    = "dotprod"

	ProfileRandomTieBreak = "DotProdRandomTieBreak"
	NameRandomTieBreak    = "dotprod-random-tie-break"

	scoreName = "DotProductScore"
)

func SchedulerOptions(schedulerName string, rule tiebreak.Rule) (frameworkruntime.Registry, []scheduler.Option, error) {
	profile, err := fgd.GPUShareProfile(schedulerName, rule.ScorePlugins(scoreName))
	if err != nil {
		return nil, nil, fmt.Errorf("alibabadotprod.SchedulerOptions: %w", err)
	}
	registry := fgd.GPUShareRegistryWithScorer(fgd.LeastFreeGPUs, fgd.NodeScorer{Name: scoreName, Score: score})
	for name, factory := range rule.Registry() {
		registry[name] = factory
	}
	return registry, append([]scheduler.Option{scheduler.WithProfiles(profile)}, rule.SchedulerOptions()...), nil
}
