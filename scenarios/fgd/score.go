package fgd

import (
	"errors"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
	"math"
)

// ErrDoesNotFit is the error ScoreAndGPUIndexes returns when req does not fit on node
// at all: no single GPU has enough free share for a <1-GPU request, or fewer than
// req.GPUCount GPUs are fully idle for a >=1-GPU request.
var ErrDoesNotFit = errors.New("fgd: the request does not fit on the node")

// maxScore is kube-scheduler's framework.MaxNodeScore, the top of a ScorePlugin's
// score range; ScoreAndGPUIndexes does not import the scheduler framework package
// itself, to keep this file testable without it.
const maxScore = 100

const fragmentationSigmoidDivisor = 1000

// ScoreAndGPUIndexes computes FGD's score for placing req on node, and which of
// node's GPUs it would be placed at (public FGD implementation's
// calculateGpuShareFragExtendScore, pkg/simulator/plugin/fgd_score.go).
//
// A request that asks for no GPU (GPUCount == 0) takes CPU only: it gets a score from
// the fragmentation change of the CPU it takes, and no GPU is chosen. The public
// implementation scores such a Pod at framework.MaxNodeScore only when its request is
// empty altogether (len(podReq) == 0); a Pod that asks for CPU goes on to this
// calculation.
//
// A request with GPUCount == 1 and MilliGPU < 1000 shares a GPU:
// every GPU with enough free share is tried in ascending index order,
// and the one whose tentative placement leaves node with the smallest fragmentation
// (equivalently, the largest fragmentation decrease, and so the highest score) is
// chosen; ties keep the first (lowest-index) GPU tried, because a later equal score
// does not beat the incumbent. Any other request (GPUCount > 1, or MilliGPU == 1000)
// takes whole GPUs: the GPUCount lowest-indexed fully
// idle GPUs (free == 1000) are chosen without comparing alternatives, and the score is
// the fragmentation decrease from placing on exactly those GPUs.
func ScoreAndGPUIndexes(node fragmentation.NodeState, req fragmentation.Request, dist fragmentation.Distribution) (score int64, gpuIndexes []int, err error) {
	before := fragmentation.FragmentationAmount(node, dist)

	if req.GPUCount == 0 {
		after := fragmentation.FragmentationAmount(placeOnGPUs(node, req, nil), dist)
		return fragmentationScore(before, after), nil, nil
	}

	if req.GPUCount == 1 && req.MilliGPU < gpuCapacityMilli {
		bestScore := int64(-1)
		bestIndex := -1
		for i, free := range node.GPUFreeMilli {
			if free < req.MilliGPU {
				continue
			}
			after := fragmentation.FragmentationAmount(placeOnGPU(node, req, i), dist)
			s := fragmentationScore(before, after)
			if bestIndex == -1 || s > bestScore {
				bestScore, bestIndex = s, i
			}
		}
		if bestIndex == -1 {
			return 0, nil, ErrDoesNotFit
		}
		return bestScore, []int{bestIndex}, nil
	}

	idle := make([]int, 0, req.GPUCount)
	for i, free := range node.GPUFreeMilli {
		if free == gpuCapacityMilli {
			idle = append(idle, i)
			if len(idle) == req.GPUCount {
				break
			}
		}
	}
	if len(idle) < req.GPUCount {
		return 0, nil, ErrDoesNotFit
	}
	after := fragmentation.FragmentationAmount(placeOnGPUs(node, req, idle), dist)
	return fragmentationScore(before, after), idle, nil
}

func fragmentationScore(before, after float64) int64 {
	return int64(sigmoid((before-after)/fragmentationSigmoidDivisor) * maxScore)
}

func sigmoid(x float64) float64 {
	return 1 / (1 + math.Exp(-x))
}

func placeOnGPU(node fragmentation.NodeState, req fragmentation.Request, i int) fragmentation.NodeState {
	out := node
	out.MilliCPUFree -= req.MilliCPU
	out.GPUFreeMilli = append([]int64(nil), node.GPUFreeMilli...)
	out.GPUFreeMilli[i] -= req.MilliGPU
	return out
}

func placeOnGPUs(node fragmentation.NodeState, req fragmentation.Request, indexes []int) fragmentation.NodeState {
	out := node
	out.MilliCPUFree -= req.MilliCPU
	out.GPUFreeMilli = append([]int64(nil), node.GPUFreeMilli...)
	for _, i := range indexes {
		out.GPUFreeMilli[i] -= req.MilliGPU
	}
	return out
}
