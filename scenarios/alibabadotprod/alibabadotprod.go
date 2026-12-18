package alibabadotprod

import "github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"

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
