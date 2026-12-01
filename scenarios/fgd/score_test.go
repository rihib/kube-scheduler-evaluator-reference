package fgd

import (
	"errors"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
	"testing"
)

// 1枚に満たない要求（GPUCount=1, MilliGPU<1000）は、空きのある各 GPU に仮に置き、
// 断片化の増え方が最も小さい GPU を選ぶ。GPU0（空き300）に置くと、分布にある
// もっと大きい要求（250）がもう GPU0 に収まらなくなって断片化が増えるが、
// GPU1（空き1000）に置いても分布の要求は収まり続けるので、断片化は変わらない。
// 断片化を減らさない（変わらない）GPU1 が選ばれる。
func TestScoreAndGPUIndexes_SharedRequest_PicksGPUWithSmallestFragmentationIncrease(t *testing.T) {
	node := fragmentation.NodeState{
		MilliCPUFree: 100000,
		GPUFreeMilli: []int64{300, 1000},
	}
	req := fragmentation.Request{MilliGPU: 200, GPUCount: 1}
	dist := fragmentation.Distribution{
		{Request: fragmentation.Request{MilliGPU: 250, GPUCount: 1}, Weight: 1.0},
	}

	score, gpuIndexes, err := ScoreAndGPUIndexes(node, req, dist)
	if err != nil {
		t.Fatalf("ScoreAndGPUIndexes() error = %v", err)
	}
	if len(gpuIndexes) != 1 || gpuIndexes[0] != 1 {
		t.Fatalf("gpuIndexes = %v, want [1] (GPU0 would make the 250-milli class no longer fit on it)", gpuIndexes)
	}
	// fragBefore=0 (分布の要求は GPU0 にも GPU1 にも収まる); GPU1 に置いても
	// fragAfter=0 のまま変わらないので、sigmoid(0)*100=50 になる。
	if score != 50 {
		t.Errorf("score = %d, want 50 (sigmoid(0)*100, since placing on GPU1 keeps the distribution's class fitting)", score)
	}
}

// 同点のとき（断片化の増え方が複数の GPU で同じとき）は、番号の小さい方を選ぶ。
func TestScoreAndGPUIndexes_SharedRequest_TiesBreakToLowestIndex(t *testing.T) {
	node := fragmentation.NodeState{
		MilliCPUFree: 100000,
		GPUFreeMilli: []int64{1000, 1000},
	}
	req := fragmentation.Request{MilliGPU: 200, GPUCount: 1}
	dist := fragmentation.Distribution{
		{Request: fragmentation.Request{MilliGPU: 100, GPUCount: 1}, Weight: 1.0},
	}

	_, gpuIndexes, err := ScoreAndGPUIndexes(node, req, dist)
	if err != nil {
		t.Fatalf("ScoreAndGPUIndexes() error = %v", err)
	}
	if len(gpuIndexes) != 1 || gpuIndexes[0] != 0 {
		t.Errorf("gpuIndexes = %v, want [0] (both GPUs score equally, lowest index wins)", gpuIndexes)
	}
}

// 1枚に満たない要求が、空きのある GPU がどれも要求に満たないときは、その
// ノードには置けないというエラーになる。
func TestScoreAndGPUIndexes_SharedRequest_ErrorsWhenNoGPUHasEnoughFreeMilli(t *testing.T) {
	node := fragmentation.NodeState{MilliCPUFree: 100000, GPUFreeMilli: []int64{100, 100}}
	req := fragmentation.Request{MilliGPU: 200, GPUCount: 1}

	_, _, err := ScoreAndGPUIndexes(node, req, nil)
	if !errors.Is(err, ErrDoesNotFit) {
		t.Errorf("err = %v, want ErrDoesNotFit", err)
	}
}

// 1枚以上の要求（フルの GPU 1枚以上）は、空いている（空きが満タンの）GPU を、
// 番号の小さい順に取る。GPU1 は空きが500で満タンではないので飛ばされ、
// GPU0 と GPU2 が選ばれる。
func TestScoreAndGPUIndexes_WholeGPURequest_PicksIdleGPUsInAscendingOrder(t *testing.T) {
	node := fragmentation.NodeState{
		MilliCPUFree: 100000,
		GPUFreeMilli: []int64{1000, 500, 1000, 1000},
	}
	req := fragmentation.Request{MilliGPU: 1000, GPUCount: 2}

	_, gpuIndexes, err := ScoreAndGPUIndexes(node, req, nil)
	if err != nil {
		t.Fatalf("ScoreAndGPUIndexes() error = %v", err)
	}
	if len(gpuIndexes) != 2 || gpuIndexes[0] != 0 || gpuIndexes[1] != 2 {
		t.Errorf("gpuIndexes = %v, want [0 2]", gpuIndexes)
	}
}

// 1枚以上の要求で、満タンの GPU が要求の枚数に足りないときは、そのノードには
// 置けないというエラーになる。
func TestScoreAndGPUIndexes_WholeGPURequest_ErrorsWhenNotEnoughIdleGPUs(t *testing.T) {
	node := fragmentation.NodeState{MilliCPUFree: 100000, GPUFreeMilli: []int64{1000, 500}}
	req := fragmentation.Request{MilliGPU: 1000, GPUCount: 2}

	_, _, err := ScoreAndGPUIndexes(node, req, nil)
	if !errors.Is(err, ErrDoesNotFit) {
		t.Errorf("err = %v, want ErrDoesNotFit", err)
	}
}

// MilliGPU がちょうど 1000（1枚に満たない要求とフルGPUの要求の境界）のときは、
// 1枚以上の要求と同じ扱いになり、空いている（満タンの）GPU を番号の小さい順に
// 取る。1 枚以上の要求は「GPUCount>1、または MilliGPU==1000」なので、GPUCount==1
// であっても 1000 ちょうどは「1 枚に満たない要求」側
// （`req.MilliGPU < gpuCapacityMilli`）に落ちてはならない。
func TestScoreAndGPUIndexes_WholeGPURequest_MilliGPUExactly1000WithGPUCountOne(t *testing.T) {
	node := fragmentation.NodeState{MilliCPUFree: 100000, GPUFreeMilli: []int64{500, 1000, 1000}}
	req := fragmentation.Request{MilliGPU: 1000, GPUCount: 1}

	_, gpuIndexes, err := ScoreAndGPUIndexes(node, req, nil)
	if err != nil {
		t.Fatalf("ScoreAndGPUIndexes() error = %v", err)
	}
	if len(gpuIndexes) != 1 || gpuIndexes[0] != 1 {
		t.Errorf("gpuIndexes = %v, want [1] (the first fully-idle GPU, index 1; index 0 has only 500 free)", gpuIndexes)
	}
}
