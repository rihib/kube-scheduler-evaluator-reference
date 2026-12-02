package fragmentation

import (
	"slices"
	"strings"
)

// FragmentationAmount computes the amount of fragmentation of node's GPUs with respect
// to dist (public FGD implementation's NodeGpuShareFragAmountScore, pkg/utils/frag.go).
// For each class in dist, it asks whether the class's Request would fit on node
// (fragTypeOf); when it would ("Q3Satisfied": enough CPU, and some single GPU has
// enough free share), only the free share of GPUs individually too small for the
// class's MilliGPU is wasted. In every other case — not enough CPU, no single GPU big
// enough, a CPU-only class (which never touches a GPU at all), or a GPU type mismatch —
// the class's request cannot usefully claim node's free GPU share at all, so node's
// entire free GPU share counts as wasted with respect to that class. Each class's
// contribution is weighted by its Weight, so a Distribution whose weights sum to 1
// yields a fragmentation amount that is a weighted average over node's total free GPU
// share.
func FragmentationAmount(node NodeState, dist Distribution) float64 {
	gpuFreeTotal := sumMilli(node.GPUFreeMilli)

	var amount float64
	for _, cw := range dist {
		switch fragTypeOf(node, cw.Request) {
		case fragQ3Satisfied:
			amount += cw.Weight * float64(tooSmallGPUFreeMilli(node, cw.Request))
		default:
			amount += cw.Weight * float64(gpuFreeTotal)
		}
	}
	return amount
}

type fragType int

const (
	fragWasted fragType = iota
	fragQ3Satisfied
)

func fragTypeOf(node NodeState, req Request) fragType {
	if req.GPUCount == 0 {
		return fragWasted
	}
	if !gpuTypeMatches(req.GPUType, node.GPUType) {
		return fragWasted
	}
	if !canHostOnGPU(node, req) {
		return fragWasted
	}
	if node.MilliCPUFree < req.MilliCPU {
		return fragWasted
	}
	return fragQ3Satisfied
}

func gpuTypeMatches(requested, nodeType string) bool {
	if requested == "" {
		return true
	}
	return slices.Contains(strings.Split(requested, "|"), nodeType)
}

func canHostOnGPU(node NodeState, req Request) bool {
	fitting := 0
	for _, free := range node.GPUFreeMilli {
		if free >= req.MilliGPU {
			fitting++
		}
	}
	return fitting >= req.GPUCount
}

func tooSmallGPUFreeMilli(node NodeState, req Request) int64 {
	var wasted int64
	for _, free := range node.GPUFreeMilli {
		if free < req.MilliGPU {
			wasted += free
		}
	}
	return wasted
}

func sumMilli(milli []int64) int64 {
	var total int64
	for _, m := range milli {
		total += m
	}
	return total
}
