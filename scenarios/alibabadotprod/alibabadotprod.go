// Package alibabadotprod is DotProd: it gives the highest score to the node whose CPU and
// GPU share left make the smallest dot product with the Pod's request, both taken over the
// sizes of the largest node the Alibaba trace has (128 cores, 8 GPUs), and chooses the
// GPUs of a shared-GPU Pod like the public FGD implementation's -gpusel best does. It is
// the score of the public implementation run with -dimext merge -norm max.
//
// Like the public implementation, it does not stretch the scores to [0, 100]. On a node
// much larger than 128 cores and 8 GPUs the dot product of a large Pod exceeds 2 and the
// score falls below 0 (a Pod that asks for 400 cores on a 512-core node scores -525).
// kube-scheduler refuses a score outside [0, 100] (framework/runtime/framework.go of
// k8s.io/kubernetes v1.32.7), so a run whose nodes are that large does not finish.
//
// It reads GPUs from Alibaba's annotations, so it only runs an input in Alibaba's shape,
// and is not one of the schedulers every experiment can choose from.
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

// Profile and Name are how a record's header names DotProd and how an experiment
// chooses it; the ones with RandomTieBreak are DotProd that breaks ties at random.
const (
	Profile = "DotProd"
	Name    = "dotprod"

	ProfileRandomTieBreak = "DotProdRandomTieBreak"
	NameRandomTieBreak    = "dotprod-random-tie-break"

	scoreName = "DotProductScore"
)

// SchedulerOptions returns the registry and scheduler.Options that run DotProd under
// kube-scheduler on schedulerName, breaking ties of the score by rule.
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
