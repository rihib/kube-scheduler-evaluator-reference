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
// A request with GPUCount == 0 (a CPU-only Pod) is scored by the fragmentation its CPU
// causes, and takes no GPU: public FGD implementation scores it the same way.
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

	idle, err := FirstIdleGPUs(node, req.GPUCount)
	if err != nil {
		return 0, nil, err
	}
	after := fragmentation.FragmentationAmount(placeOnGPUs(node, req, idle), dist)
	return fragmentationScore(before, after), idle, nil
}

// FirstIdleGPUs returns the count GPUs of node with the smallest indexes that nobody
// uses, or ErrDoesNotFit when node has fewer.
func FirstIdleGPUs(node fragmentation.NodeState, count int) ([]int, error) {
	idle := make([]int, 0, count)
	for i, free := range node.GPUFreeMilli {
		if len(idle) == count {
			break
		}
		if free == gpuCapacityMilli {
			idle = append(idle, i)
		}
	}
	if len(idle) < count {
		return nil, ErrDoesNotFit
	}
	return idle, nil
}

// LeastFreeGPUs chooses the GPUs of req on node the way the public implementation's
// "best" does: a request for less than one GPU takes the GPU with the least free share
// that still fits it (the lowest index among equals), and any other request takes the
// idle GPUs with the smallest indexes. It returns ErrDoesNotFit when node has none.
func LeastFreeGPUs(node fragmentation.NodeState, req fragmentation.Request) ([]int, error) {
	if req.GPUCount == 1 && req.MilliGPU < gpuCapacityMilli {
		best := -1
		for i, free := range node.GPUFreeMilli {
			if free >= req.MilliGPU && (best == -1 || free < node.GPUFreeMilli[best]) {
				best = i
			}
		}
		if best == -1 {
			return nil, ErrDoesNotFit
		}
		return []int{best}, nil
	}
	return FirstIdleGPUs(node, req.GPUCount)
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
