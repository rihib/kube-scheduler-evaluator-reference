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

	var byType [fragTypeCount]float64
	for _, cw := range dist {
		if t := fragTypeOf(node, cw.Request); t == fragQ3Satisfied {
			tooSmall := tooSmallGPUFreeMilli(node, cw.Request)
			byType[fragQ2LackGPU] += roundedProduct(cw.Weight, float64(tooSmall))
			byType[fragQ3Satisfied] += roundedProduct(cw.Weight, float64(gpuFreeTotal-tooSmall))
		} else {
			byType[t] += roundedProduct(cw.Weight, float64(gpuFreeTotal))
		}
	}

	var amount float64
	for t, v := range byType {
		if fragType(t) != fragQ3Satisfied {
			amount += v
		}
	}
	return amount
}

func roundedProduct(a, b float64) float64 {
	return float64(a * b)
}

type fragType int

const (
	fragQ1LackBoth fragType = iota
	fragQ2LackGPU
	fragQ3Satisfied
	fragQ4LackCPU
	fragCPUOnlyFits
	fragCPUOnlyLacksCPU
	fragNoAccess
	fragTypeCount
)

func fragTypeOf(node NodeState, req Request) fragType {
	cpuEnough := node.MilliCPUFree >= req.MilliCPU
	if req.GPUCount == 0 {
		if cpuEnough {
			return fragCPUOnlyFits
		}
		return fragCPUOnlyLacksCPU
	}
	if !gpuTypeMatches(req.GPUType, node.GPUType) {
		return fragNoAccess
	}
	if canHostOnGPU(node, req) {
		if cpuEnough {
			return fragQ3Satisfied
		}
		return fragQ4LackCPU
	}
	if cpuEnough {
		return fragQ2LackGPU
	}
	return fragQ1LackBoth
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
