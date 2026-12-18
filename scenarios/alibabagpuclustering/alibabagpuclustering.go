// Package alibabagpuclustering is GpuClustering, the score of the public FGD
// implementation run with -GpuClustering.
package alibabagpuclustering

import "github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"

const (
	maxSpecGPUMilli = 8000
	maxScore        = 100
	noGPUPodScore   = maxScore / 4
)

func score(node fragmentation.NodeState, req fragmentation.Request) (int64, error) {
	var left int64
	for _, free := range node.GPUFreeMilli {
		left += free
	}
	return maxScore/4*(maxSpecGPUMilli-left)/maxSpecGPUMilli + noGPUPodScore, nil
}
