package fragmentation

import "testing"

func approxEqualDelta(got, want, delta float64) bool {
	diff := got - want
	if diff < 0 {
		diff = -diff
	}
	return diff <= delta
}

// 公開の実装のテスト（pkg/utils/frag_test.go の TestNodeGpuShareFragAmount）と同じ
// 入力で、手で求めた値と一致する。CPU の空きが要求に足りない（Q4LackCpu）ので、
// このノードの GPU の空きの合計（200+1000+1000+500=2700）がそのまま重み分だけ
// 断片化に数えられる: 0.0933 * 2700 = 251.91。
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

// CPU も、要求を満たすだけの空きを持つ単体の GPU もあるとき（Q3Satisfied）、断片化に
// 数えられるのは要求に満たない GPU の空きだけである。GPU0（空き200 < 要求500）だけが
// 数えられ、GPU1（空き1000 >= 500）は数えられない。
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

// CPU だけを求めるクラス（GPUCount 0）は、CPU が足りていても（XLSatisfied）、GPU を
// まったく使わないので、ノードの GPU の空きの合計がそのまま断片化に数えられる。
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

// GPU の型が合わないクラス（NoAccess）も、ノードの GPU の空きの合計がそのまま
// 断片化に数えられる。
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

// 「|」で並べた型のどれか 1 つがノードの型と同じなら、型は合う。型が合うので、
// 要求を満たす GPU が空いていれば断片化は 0 になる。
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

// 並べた型のどれもノードの型と同じでなければ、型は合わない。型の一部が同じ
// だけ（V100 と V100M16）では同じとみなさない。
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

// CPU は足りるが、単体で要求を満たす GPU が無いクラス（Q2LackGpu）も、GPU の
// 空きの合計がそのまま断片化に数えられる。CPU 不足（Q1LackBoth）と混ざると
// 見分けがつかないので、CPU は十分な状態で確かめる。
func TestFragmentationAmount_Q2LackGpuCountsWholeGPUFreeWhenCPUIsEnough(t *testing.T) {
	node := NodeState{
		MilliCPUFree: 100000,
		GPUFreeMilli: []int64{200, 300},
	}
	dist := Distribution{
		// CPU は足りる(100000>=1000)が、要求(500)を単体で満たすGPUが無い
		// (200, 300 のどちらも500未満): Q2LackGpu。
		{Request: Request{MilliCPU: 1000, MilliGPU: 500, GPUCount: 1}, Weight: 1.0},
	}

	got := FragmentationAmount(node, dist)
	if !approxEqualDelta(got, 500, 1e-9) {
		t.Errorf("FragmentationAmount() = %v, want 500 (whole GPU free counted: no single GPU is big enough, even though CPU is enough)", got)
	}
}

// CPU も GPU も不足するクラス（Q1LackBoth）も、GPU の空きの合計がそのまま断片化に
// 数えられる。複数のクラスは重み付きで積み上がる。
func TestFragmentationAmount_SumsAcrossMultipleClasses(t *testing.T) {
	node := NodeState{
		MilliCPUFree: 100,
		GPUFreeMilli: []int64{300},
	}
	dist := Distribution{
		// Q1LackBoth: CPU不足、GPUも要求(500)に満たない(空き300)。
		{Request: Request{MilliCPU: 1000, MilliGPU: 500, GPUCount: 1}, Weight: 0.6},
		// XLSatisfied: CPUだけの要求で、CPUが足りている。
		{Request: Request{MilliCPU: 50}, Weight: 0.4},
	}

	got := FragmentationAmount(node, dist)
	want := 0.6*300 + 0.4*300
	if !approxEqualDelta(got, want, 1e-9) {
		t.Errorf("FragmentationAmount() = %v, want %v", got, want)
	}
}
