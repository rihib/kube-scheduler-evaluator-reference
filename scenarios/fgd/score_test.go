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

func originalLogDistribution() fragmentation.Distribution {
	classes := []struct {
		request fragmentation.Request
		count   int
	}{
		{fragmentation.Request{MilliCPU: 3152, MilliGPU: 810, GPUCount: 1}, 1047},
		{fragmentation.Request{MilliCPU: 11300, MilliGPU: 1000, GPUCount: 1}, 874},
		{fragmentation.Request{MilliCPU: 11400, MilliGPU: 1000, GPUCount: 1}, 599},
		{fragmentation.Request{MilliCPU: 3152, MilliGPU: 1000, GPUCount: 1}, 470},
		{fragmentation.Request{MilliCPU: 11908, MilliGPU: 470, GPUCount: 1}, 388},
		{fragmentation.Request{MilliCPU: 12500}, 366},
		{fragmentation.Request{MilliCPU: 8000, MilliGPU: 470, GPUCount: 1}, 360},
		{fragmentation.Request{MilliCPU: 12000, MilliGPU: 1000, GPUCount: 1}, 326},
		{fragmentation.Request{MilliCPU: 32000}, 290},
		{fragmentation.Request{MilliCPU: 18708, MilliGPU: 1000, GPUCount: 1}, 255},
		{fragmentation.Request{MilliCPU: 11908, MilliGPU: 650, GPUCount: 1}, 237},
		{fragmentation.Request{MilliCPU: 4000, MilliGPU: 320, GPUCount: 1}, 232},
		{fragmentation.Request{MilliCPU: 9810, MilliGPU: 1000, GPUCount: 1}, 195},
		{fragmentation.Request{MilliCPU: 8000}, 185},
		{fragmentation.Request{MilliCPU: 8000, MilliGPU: 1000, GPUCount: 1}, 164},
		{fragmentation.Request{MilliCPU: 4000, MilliGPU: 1000, GPUCount: 1}, 159},
		{fragmentation.Request{MilliCPU: 15700, MilliGPU: 1000, GPUCount: 1}, 158},
		{fragmentation.Request{MilliCPU: 11908, MilliGPU: 1000, GPUCount: 1}, 153},
		{fragmentation.Request{MilliCPU: 16000, MilliGPU: 1000, GPUCount: 1}, 150},
		{fragmentation.Request{MilliCPU: 4000, MilliGPU: 230, GPUCount: 1}, 122},
		{fragmentation.Request{MilliCPU: 15400}, 120},
		{fragmentation.Request{MilliCPU: 6000, MilliGPU: 460, GPUCount: 1}, 120},
		{fragmentation.Request{MilliCPU: 16500}, 95},
		{fragmentation.Request{MilliCPU: 14200, MilliGPU: 1000, GPUCount: 1}, 93},
		{fragmentation.Request{MilliCPU: 24200, MilliGPU: 1000, GPUCount: 1}, 84},
		{fragmentation.Request{MilliCPU: 3152, MilliGPU: 590, GPUCount: 1}, 75},
		{fragmentation.Request{MilliCPU: 8000, MilliGPU: 320, GPUCount: 1}, 72},
		{fragmentation.Request{MilliCPU: 4152, MilliGPU: 550, GPUCount: 1}, 72},
		{fragmentation.Request{MilliCPU: 11900, MilliGPU: 1000, GPUCount: 1}, 55},
		{fragmentation.Request{MilliCPU: 4000, MilliGPU: 160, GPUCount: 1}, 54},
		{fragmentation.Request{MilliCPU: 4152, MilliGPU: 370, GPUCount: 1}, 45},
		{fragmentation.Request{MilliCPU: 4000, MilliGPU: 220, GPUCount: 1}, 43},
		{fragmentation.Request{MilliCPU: 8200, MilliGPU: 1000, GPUCount: 1}, 41},
		{fragmentation.Request{MilliCPU: 15200, MilliGPU: 1000, GPUCount: 1}, 36},
		{fragmentation.Request{MilliCPU: 4152, MilliGPU: 810, GPUCount: 1}, 31},
	}
	const allPods = 8152
	var requests []fragmentation.Request
	for _, c := range classes {
		for range c.count {
			requests = append(requests, c.request)
		}
	}
	for cpu := int64(1); len(requests) < allPods; cpu++ {
		requests = append(requests, fragmentation.Request{MilliCPU: cpu, MilliGPU: 1000, GPUCount: 1})
	}
	dist := fragmentation.BuildDistribution(requests)
	return dist
}

func TestScoreAndGPUIndexes_CPUOnlyRequestOnNodesWithOnlyFragmentedGPUs_ScoresTheWayTheOriginalSimulatorLogged(t *testing.T) {
	dist := originalLogDistribution()
	req := fragmentation.Request{MilliCPU: 15400}

	tests := []struct {
		name string
		node fragmentation.NodeState
		want int64
	}{
		{"0305-openb-node-0484", fragmentation.NodeState{MilliCPUFree: 24992, GPUFreeMilli: []int64{190, 0, 190, 0, 0, 0, 190, 190}}, 49},
		{"0306-openb-node-0793", fragmentation.NodeState{MilliCPUFree: 19930, GPUFreeMilli: []int64{60, 0, 0, 0, 0, 0, 190, 0}}, 50},
	}
	for _, tt := range tests {
		score, _, err := ScoreAndGPUIndexes(tt.node, req, dist)
		if err != nil {
			t.Fatalf("%s: ScoreAndGPUIndexes() error = %v", tt.name, err)
		}
		if score != tt.want {
			t.Errorf("%s: score = %d, want %d (the score the original simulator logged for pod openb-pod-3051 on this node)", tt.name, score, tt.want)
		}
	}
}

func TestFragmentationAmount_BucketsSummedInIndexOrder_EqualsTheOriginalSimulatorLoggedValue(t *testing.T) {
	dist := originalLogDistribution()
	node := fragmentation.NodeState{MilliCPUFree: 18684, GPUFreeMilli: []int64{0, 0, 0, 190, 0, 70, 190, 190}}

	got := fragmentation.FragmentationAmount(node, dist)

	if want := 636.03656966263179; got != want {
		t.Errorf("FragmentationAmount = %.17g, want %.17g", got, want)
	}
}
