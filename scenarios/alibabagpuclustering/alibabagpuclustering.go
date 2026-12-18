// Package alibabagpuclustering is GpuClustering, the score of the public FGD
// implementation run with -GpuClustering.
package alibabagpuclustering

import (
	"fmt"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
)

const (
	gpuCapacityMilli = 1000
	maxSpecGPUMilli  = 8000
	maxScore         = 100
	noGPUPodScore    = maxScore / 4
	mixedTagScore    = maxScore * 2 / 4
	onlyOwnTagScore  = maxScore * 3 / 4
)

func score(node fragmentation.NodeState, req fragmentation.Request) (int64, error) {
	if req.GPUCount == 0 {
		return 0, nil
	}
	var left int64
	for _, free := range node.GPUFreeMilli {
		left += free
	}
	bonus := maxScore / 4 * (maxSpecGPUMilli - left) / maxSpecGPUMilli

	tags := make(map[string]bool)
	for _, pod := range node.GPUPods {
		tags[tag(pod)] = true
	}
	if tags[tag(req)] {
		if len(tags) == 1 {
			return bonus + onlyOwnTagScore, nil
		}
		return bonus + mixedTagScore, nil
	}
	if len(tags) == 0 {
		return bonus + noGPUPodScore, nil
	}
	return bonus, nil
}

func tag(req fragmentation.Request) string {
	if req.GPUCount == 1 && req.MilliGPU < gpuCapacityMilli {
		return "share-gpu"
	}
	return fmt.Sprintf("%d-gpu", req.GPUCount)
}
