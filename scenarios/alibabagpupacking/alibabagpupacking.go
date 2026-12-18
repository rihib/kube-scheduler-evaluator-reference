// Package alibabagpupacking is GpuPacking: it fills the GPUs already in use first, then
// the idle GPUs of a node already in use, and an idle node last. A node whose GPUs are all
// idle scores 33 minus its number of GPUs, a node where the Pod has to take idle GPUs of a
// node in use scores 50 minus the number of idle GPUs it takes, and a node whose GPUs in
// use hold the Pod scores 100 minus a tenth of the percentages of free share left on those
// GPUs; none of the three falls below the floor of its tier (the number of GPUs, 33, 50). A
// Pod that asks for no GPU scores 0 on every node. It chooses the GPUs of a shared-GPU Pod
// like the public FGD implementation's -gpusel best does. It is the score of the public
// implementation run with -GpuPacking.
//
// Unlike BestFit and DotProd it does not read the node's CPU or the size of the largest
// node, and it does not stretch the scores.
//
// It reads GPUs from Alibaba's annotations, so it only runs an input in Alibaba's shape,
// and is not one of the schedulers every experiment can choose from.
package alibabagpupacking

import (
	"fmt"
	"sort"

	"k8s.io/kubernetes/pkg/scheduler"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/tiebreak"
)

// Profile and Name are how a record's header names GpuPacking and how an experiment
// chooses it; the ones with RandomTieBreak are GpuPacking that breaks ties at random.
const (
	Profile = "GpuPacking"
	Name    = "gpupacking"

	ProfileRandomTieBreak = "GpuPackingRandomTieBreak"
	NameRandomTieBreak    = "gpupacking-random-tie-break"

	scoreName = "GpuPackingScore"
)

// SchedulerOptions returns the registry and scheduler.Options that run GpuPacking under
// kube-scheduler on schedulerName, breaking ties of the score by rule.
func SchedulerOptions(schedulerName string, rule tiebreak.Rule) (frameworkruntime.Registry, []scheduler.Option, error) {
	return fgd.ScorerSchedulerOptions(schedulerName, fgd.LeastFreeGPUs, fgd.NodeScorer{Name: scoreName, Score: score}, rule)
}

const (
	gpuCapacityMilli = 1000

	percentOfCapacity    = 100
	percentPerScorePoint = 10

	idleNodeScore = 33
	idleGPUScore  = 50
	maxScore      = 100
)

func score(node fragmentation.NodeState, req fragmentation.Request) (int64, error) {
	if req.GPUCount == 0 || req.MilliGPU <= 0 {
		return 0, nil
	}
	if idleGPUs(node.GPUFreeMilli) == len(node.GPUFreeMilli) {
		return max(idleNodeScore-int64(len(node.GPUFreeMilli)), int64(len(node.GPUFreeMilli))), nil
	}

	toUse := gpusToUse(node.GPUFreeMilli, req)
	if len(toUse) < req.GPUCount {
		return 0, fmt.Errorf("alibabagpupacking: %w", fgd.ErrDoesNotFit)
	}
	if idleToUse := idleGPUs(toUse); idleToUse > 0 {
		return max(idleGPUScore-int64(idleToUse), idleNodeScore), nil
	}

	var freePercent int64
	for _, free := range toUse {
		freePercent += free * percentOfCapacity / gpuCapacityMilli
	}
	return max(maxScore-freePercent/percentPerScorePoint, idleGPUScore), nil
}

func idleGPUs(free []int64) int {
	var idle int
	for _, f := range free {
		if f == gpuCapacityMilli {
			idle++
		}
	}
	return idle
}

func gpusToUse(free []int64, req fragmentation.Request) []int64 {
	sorted := append([]int64(nil), free...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	var chosen []int64
	for _, f := range sorted {
		if len(chosen) == req.GPUCount {
			break
		}
		if req.MilliGPU <= f {
			chosen = append(chosen, f)
		}
	}
	return chosen
}
