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

const (
	Profile = "GpuPacking"
	Name    = "gpupacking"

	scoreName = "GpuPackingScore"
)

// SchedulerOptions returns the registry and scheduler.Options that run GpuPacking under
// kube-scheduler on schedulerName, breaking ties of the score by rule.
func SchedulerOptions(schedulerName string, rule tiebreak.Rule) (frameworkruntime.Registry, []scheduler.Option, error) {
	return fgd.ScorerSchedulerOptions(schedulerName, mostFreeGPU, fgd.NodeScorer{Name: scoreName, Score: score}, rule)
}

const (
	gpuCapacityMilli = 1000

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

	var freeRatio int64
	for _, free := range toUse {
		freeRatio += free * 100 / gpuCapacityMilli
	}
	return max(maxScore-freeRatio/10, idleGPUScore), nil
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

func mostFreeGPU(node fragmentation.NodeState, req fragmentation.Request) ([]int, error) {
	if req.GPUCount == 1 && req.MilliGPU < gpuCapacityMilli {
		best := -1
		for i, free := range node.GPUFreeMilli {
			if free >= req.MilliGPU && (best == -1 || free > node.GPUFreeMilli[best]) {
				best = i
			}
		}
		if best == -1 {
			return nil, fgd.ErrDoesNotFit
		}
		return []int{best}, nil
	}
	return fgd.FirstIdleGPUs(node, req.GPUCount)
}
