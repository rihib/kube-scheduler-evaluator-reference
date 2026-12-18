package alibababestfit

import (
	"fmt"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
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
