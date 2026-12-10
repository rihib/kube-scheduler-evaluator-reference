package fgd

import (
	"errors"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
	"testing"
)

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
	if score != 50 {
		t.Errorf("score = %d, want 50 (sigmoid(0)*100, since placing on GPU1 keeps the distribution's class fitting)", score)
	}
}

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

func TestScoreAndGPUIndexes_SharedRequest_ErrorsWhenNoGPUHasEnoughFreeMilli(t *testing.T) {
	node := fragmentation.NodeState{MilliCPUFree: 100000, GPUFreeMilli: []int64{100, 100}}
	req := fragmentation.Request{MilliGPU: 200, GPUCount: 1}

	_, _, err := ScoreAndGPUIndexes(node, req, nil)
	if !errors.Is(err, ErrDoesNotFit) {
		t.Errorf("err = %v, want ErrDoesNotFit", err)
	}
}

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

func TestScoreAndGPUIndexes_WholeGPURequest_ErrorsWhenNotEnoughIdleGPUs(t *testing.T) {
	node := fragmentation.NodeState{MilliCPUFree: 100000, GPUFreeMilli: []int64{1000, 500}}
	req := fragmentation.Request{MilliGPU: 1000, GPUCount: 2}

	_, _, err := ScoreAndGPUIndexes(node, req, nil)
	if !errors.Is(err, ErrDoesNotFit) {
		t.Errorf("err = %v, want ErrDoesNotFit", err)
	}
}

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

func TestScoreAndGPUIndexes_RequestWithoutGPU_ScoresByTheFragmentationChangeFromTheCPUItTakes(t *testing.T) {
	dist := fragmentation.Distribution{
		{Request: fragmentation.Request{MilliCPU: 3000, MilliGPU: 500, GPUCount: 1}, Weight: 1.0},
	}
	req := fragmentation.Request{MilliCPU: 3000}
	tight := fragmentation.NodeState{MilliCPUFree: 4000, GPUFreeMilli: []int64{1000}}
	roomy := fragmentation.NodeState{MilliCPUFree: 100000, GPUFreeMilli: []int64{1000}}

	tightScore, tightIndexes, err := ScoreAndGPUIndexes(tight, req, dist)
	if err != nil {
		t.Fatalf("ScoreAndGPUIndexes(tight) error = %v", err)
	}
	roomyScore, roomyIndexes, err := ScoreAndGPUIndexes(roomy, req, dist)
	if err != nil {
		t.Fatalf("ScoreAndGPUIndexes(roomy) error = %v", err)
	}

	if len(tightIndexes) != 0 || len(roomyIndexes) != 0 {
		t.Errorf("gpuIndexes = %v and %v, want none: the request takes no GPU", tightIndexes, roomyIndexes)
	}
	if roomyScore != 50 {
		t.Errorf("roomy score = %d, want 50 (sigmoid(0)*100: the 3000 CPU it takes changes nothing for the 500-milli class)", roomyScore)
	}
	if tightScore != 26 {
		t.Errorf("tight score = %d, want 26 (sigmoid(-1000/1000)*100 cut to an integer: taking 3000 of 4000 CPU leaves the 500-milli class unable to fit, so all 1000 milli of free GPU become wasted)", tightScore)
	}
}
