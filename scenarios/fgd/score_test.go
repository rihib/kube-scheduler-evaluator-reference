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

func TestScoreAndGPUIndexes_CPUOnlyRequest_ScoresByTheFragmentationItsCPUCausesAndTakesNoGPU(t *testing.T) {
	dist := fragmentation.Distribution{
		{Request: fragmentation.Request{MilliCPU: 1000, MilliGPU: 500, GPUCount: 1}, Weight: 1.0},
	}
	req := fragmentation.Request{MilliCPU: 1000}
	cases := []struct {
		name      string
		cpuFree   int64
		wantScore int64
	}{
		{"enough CPU is left for the class to use the idle GPU", 100000, 50},
		{"too little CPU is left, so the idle GPU is stranded", 1500, 26},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			node := fragmentation.NodeState{MilliCPUFree: tc.cpuFree, GPUFreeMilli: []int64{1000}}

			score, gpuIndexes, err := ScoreAndGPUIndexes(node, req, dist)

			if err != nil {
				t.Fatalf("ScoreAndGPUIndexes() error = %v", err)
			}
			if score != tc.wantScore {
				t.Errorf("score = %d, want %d", score, tc.wantScore)
			}
			if len(gpuIndexes) != 0 {
				t.Errorf("gpuIndexes = %v, want none for a request that asks for no GPU", gpuIndexes)
			}
		})
	}
}
