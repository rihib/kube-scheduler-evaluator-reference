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

// fragmentationSigmoidDivisor smooths the fragmentation delta before the sigmoid
// (public FGD implementation's calculateGpuShareFragExtendScore,
// pkg/simulator/plugin/fgd_score.go: "sigmoid((before-after)/1000)"). It is a fixed
// constant in the public implementation, not configurable.
const fragmentationSigmoidDivisor = 1000

// ScoreAndGPUIndexes computes FGD's score for placing req on node, and which of
// node's GPUs it would be placed at (public FGD implementation's
// calculateGpuShareFragExtendScore, pkg/simulator/plugin/fgd_score.go).
//
// req.GPUCount must be greater than 0: FGD's public implementation scores a Pod
// asking for no GPU at framework.MaxNodeScore unconditionally, without consulting
// fragmentation at all, so callers handle that case themselves before calling this
// (gpuSharePlugin and fgdScorePlugin) rather than this pure function returning a
// placeholder GPU-less score.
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

// fragmentationScore converts a fragmentation amount before and after a tentative
// placement into kube-scheduler's [0, maxScore] score range (public FGD
// implementation: "sigmoid((before-after)/1000) * framework.MaxNodeScore"). before -
// after is the fragmentation this placement would remove; sigmoid maps a removal of 0
// to the middle of the range (maxScore/2), a larger removal above maxScore/2, and an
// increase (a negative removal, when no class in dist happens to fit the GPU any
// worse) below it.
func fragmentationScore(before, after float64) int64 {
	return int64(sigmoid((before-after)/fragmentationSigmoidDivisor) * maxScore)
}

func sigmoid(x float64) float64 {
	return 1 / (1 + math.Exp(-x))
}

// placeOnGPU returns node as it would be after req (a <1-GPU request) is tentatively
// placed at GPU index i: node itself is unchanged, the same way definition.Node.Place
// (evaluator) is a pure function so a caller can try several placements without
// mutating the state it is comparing them against.
func placeOnGPU(node fragmentation.NodeState, req fragmentation.Request, i int) fragmentation.NodeState {
	out := node
	out.MilliCPUFree -= req.MilliCPU
	out.GPUFreeMilli = append([]int64(nil), node.GPUFreeMilli...)
	out.GPUFreeMilli[i] -= req.MilliGPU
	return out
}

// placeOnGPUs returns node as it would be after req (a >=1-GPU request) is
// tentatively placed at every GPU index named by indexes.
func placeOnGPUs(node fragmentation.NodeState, req fragmentation.Request, indexes []int) fragmentation.NodeState {
	out := node
	out.MilliCPUFree -= req.MilliCPU
	out.GPUFreeMilli = append([]int64(nil), node.GPUFreeMilli...)
	for _, i := range indexes {
		out.GPUFreeMilli[i] -= req.MilliGPU
	}
	return out
}
