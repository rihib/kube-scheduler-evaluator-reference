package alibabagpupacking

import (
	"sort"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
)

const (
	gpuCapacityMilli = 1000

	allIdleNodeCeiling = 33
	usedNodeCeiling    = 50
	idleTierFloor      = 33
	maxScore           = 100
)

func score(node fragmentation.NodeState, req fragmentation.Request) (int64, error) {
	if req.GPUCount == 0 || req.MilliGPU <= 0 {
		return 0, nil
	}
	if idleGPUs(node.GPUFreeMilli) == len(node.GPUFreeMilli) {
		return max(allIdleNodeCeiling-int64(len(node.GPUFreeMilli)), int64(len(node.GPUFreeMilli))), nil
	}

	toUse := gpusToUse(node.GPUFreeMilli, req)
	if idleToUse := idleGPUs(toUse); idleToUse > 0 {
		return max(usedNodeCeiling-int64(idleToUse), idleTierFloor), nil
	}

	var freeRatio int64
	for _, free := range toUse {
		freeRatio += free * 100 / gpuCapacityMilli
	}
	return max(maxScore-freeRatio/10, usedNodeCeiling), nil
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
