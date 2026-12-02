package fragmentation

import "testing"

func approxEqualDelta(got, want, delta float64) bool {
	diff := got - want
	if diff < 0 {
		diff = -diff
	}
	return diff <= delta
}

func TestFragmentationAmount_MatchesPublicImplementationFixture(t *testing.T) {
	node := NodeState{
		MilliCPUFree: 1000,
		GPUFreeMilli: []int64{200, 1000, 1000, 500},
	}
	dist := Distribution{
		{Request: Request{MilliCPU: 6000, MilliGPU: 465, GPUCount: 1}, Weight: 9.33 / 100},
	}

	got := FragmentationAmount(node, dist)
	if !approxEqualDelta(got, 251.91, 0.01) {
		t.Errorf("FragmentationAmount() = %v, want 251.91 (±0.01)", got)
	}
}

func TestFragmentationAmount_Q3SatisfiedCountsOnlyTooSmallGPUs(t *testing.T) {
	node := NodeState{
		MilliCPUFree: 10000,
		GPUFreeMilli: []int64{200, 1000},
	}
	dist := Distribution{
		{Request: Request{MilliCPU: 1000, MilliGPU: 500, GPUCount: 1}, Weight: 1.0},
	}

	got := FragmentationAmount(node, dist)
	if !approxEqualDelta(got, 200, 1e-9) {
		t.Errorf("FragmentationAmount() = %v, want 200 (only the 200-free GPU is too small)", got)
	}
}

func TestFragmentationAmount_CPUOnlyClassCountsWholeGPUFree(t *testing.T) {
	node := NodeState{
		MilliCPUFree: 5000,
		GPUFreeMilli: []int64{1000, 1000},
	}
	dist := Distribution{
		{Request: Request{MilliCPU: 1000}, Weight: 1.0},
	}

	got := FragmentationAmount(node, dist)
	if !approxEqualDelta(got, 2000, 1e-9) {
		t.Errorf("FragmentationAmount() = %v, want 2000 (whole GPU free counted, even though CPU-only request is satisfied)", got)
	}
}

func TestFragmentationAmount_GPUTypeMismatchCountsWholeGPUFree(t *testing.T) {
	node := NodeState{
		MilliCPUFree: 100000,
		GPUType:      "V100",
		GPUFreeMilli: []int64{1000},
	}
	dist := Distribution{
		{Request: Request{MilliCPU: 1000, MilliGPU: 1000, GPUCount: 1, GPUType: "A100"}, Weight: 1.0},
	}

	got := FragmentationAmount(node, dist)
	if !approxEqualDelta(got, 1000, 1e-9) {
		t.Errorf("FragmentationAmount() = %v, want 1000 (GPU type mismatch: the whole free GPU is wasted for this class)", got)
	}
}

func TestFragmentationAmount_AListedGPUTypeMatchesWhenAnyOfThemIsTheNodesType(t *testing.T) {
	node := NodeState{
		MilliCPUFree: 100000,
		GPUType:      "V100M32",
		GPUFreeMilli: []int64{1000},
	}
	dist := Distribution{
		{Request: Request{MilliCPU: 1000, MilliGPU: 1000, GPUCount: 1, GPUType: "V100M16|V100M32"}, Weight: 1.0},
	}

	got := FragmentationAmount(node, dist)
	if !approxEqualDelta(got, 0, 1e-9) {
		t.Errorf("FragmentationAmount() = %v, want 0 (the node's type is one of the listed types)", got)
	}
}

func TestFragmentationAmount_AListedGPUTypeMismatchesWhenNoneOfThemIsTheNodesType(t *testing.T) {
	node := NodeState{
		MilliCPUFree: 100000,
		GPUType:      "V100M16",
		GPUFreeMilli: []int64{1000},
	}
	dist := Distribution{
		{Request: Request{MilliCPU: 1000, MilliGPU: 1000, GPUCount: 1, GPUType: "V100|A100"}, Weight: 1.0},
	}

	got := FragmentationAmount(node, dist)
	if !approxEqualDelta(got, 1000, 1e-9) {
		t.Errorf("FragmentationAmount() = %v, want 1000 (none of the listed types is the node's type)", got)
	}
}

func TestFragmentationAmount_Q2LackGpuCountsWholeGPUFreeWhenCPUIsEnough(t *testing.T) {
	node := NodeState{
		MilliCPUFree: 100000,
		GPUFreeMilli: []int64{200, 300},
	}
	dist := Distribution{
		{Request: Request{MilliCPU: 1000, MilliGPU: 500, GPUCount: 1}, Weight: 1.0},
	}

	got := FragmentationAmount(node, dist)
	if !approxEqualDelta(got, 500, 1e-9) {
		t.Errorf("FragmentationAmount() = %v, want 500 (whole GPU free counted: no single GPU is big enough, even though CPU is enough)", got)
	}
}

func TestFragmentationAmount_SumsAcrossMultipleClasses(t *testing.T) {
	node := NodeState{
		MilliCPUFree: 100,
		GPUFreeMilli: []int64{300},
	}
	dist := Distribution{
		{Request: Request{MilliCPU: 1000, MilliGPU: 500, GPUCount: 1}, Weight: 0.6},
		{Request: Request{MilliCPU: 50}, Weight: 0.4},
	}

	got := FragmentationAmount(node, dist)
	want := 0.6*300 + 0.4*300
	if !approxEqualDelta(got, want, 1e-9) {
		t.Errorf("FragmentationAmount() = %v, want %v", got, want)
	}
}
