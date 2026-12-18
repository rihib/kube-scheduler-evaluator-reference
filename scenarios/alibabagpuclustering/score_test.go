package alibabagpuclustering

import (
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
)

func gpus(milli ...int64) []int64 { return milli }

func TestScore_ANodeHoldingNoGPUPodScoresTwentyFivePlusTheShareOfItsGPUsInUse(t *testing.T) {
	node := fragmentation.NodeState{MilliCPUFree: 1000, GPUFreeMilli: gpus(1000, 1000, 1000, 1000)}
	req := fragmentation.Request{MilliCPU: 100, MilliGPU: 400, GPUCount: 1}

	got, err := score(node, req)

	if err != nil {
		t.Fatalf("score error = %v, want nil", err)
	}
	if got != 37 {
		t.Errorf("score = %d, want 37 (25 for a node with no GPU Pod, plus 25*(8000-4000)/8000 = 12, because the share is counted against 8 GPUs whatever the node has)", got)
	}
}

func TestScore_ANodeWhoseGPUPodsAllHaveThePodsOwnKindScoresSeventyFivePlusTheShareOfItsGPUsInUse(t *testing.T) {
	node := fragmentation.NodeState{
		MilliCPUFree: 1000,
		GPUFreeMilli: gpus(600, 1000, 1000, 1000),
		GPUPods:      []fragmentation.Request{{MilliCPU: 100, MilliGPU: 400, GPUCount: 1}},
	}
	req := fragmentation.Request{MilliCPU: 100, MilliGPU: 400, GPUCount: 1}

	got, err := score(node, req)

	if err != nil {
		t.Fatalf("score error = %v, want nil", err)
	}
	if got != 88 {
		t.Errorf("score = %d, want 88 (75 for a node whose only kind is the Pod's, plus 25*(8000-3600)/8000 = 13)", got)
	}
}

func TestScore_ANodeWhoseGPUPodsIncludeThePodsOwnKindAndAnotherScoresFiftyPlusTheShareOfItsGPUsInUse(t *testing.T) {
	node := fragmentation.NodeState{
		MilliCPUFree: 1000,
		GPUFreeMilli: gpus(0, 0, 600, 1000),
		GPUPods: []fragmentation.Request{
			{MilliCPU: 100, MilliGPU: 400, GPUCount: 1},
			{MilliCPU: 100, MilliGPU: 1000, GPUCount: 2},
		},
	}
	req := fragmentation.Request{MilliCPU: 100, MilliGPU: 400, GPUCount: 1}

	got, err := score(node, req)

	if err != nil {
		t.Fatalf("score error = %v, want nil", err)
	}
	if got != 70 {
		t.Errorf("score = %d, want 70 (50 for a node that holds the Pod's kind and another, plus 25*(8000-1600)/8000 = 20)", got)
	}
}

func TestScore_ANodeWhoseGPUPodsAllHaveOtherKindsScoresOnlyTheShareOfItsGPUsInUse(t *testing.T) {
	node := fragmentation.NodeState{
		MilliCPUFree: 1000,
		GPUFreeMilli: gpus(0, 0, 1000, 1000),
		GPUPods:      []fragmentation.Request{{MilliCPU: 100, MilliGPU: 1000, GPUCount: 2}},
	}
	req := fragmentation.Request{MilliCPU: 100, MilliGPU: 400, GPUCount: 1}

	got, err := score(node, req)

	if err != nil {
		t.Fatalf("score error = %v, want nil", err)
	}
	if got != 18 {
		t.Errorf("score = %d, want 18 (no base for a node that holds only other kinds, plus 25*(8000-2000)/8000 = 18)", got)
	}
}

func TestScore_ACPUOnlyPodScoresZeroOnAnyNode(t *testing.T) {
	node := fragmentation.NodeState{
		MilliCPUFree: 1000,
		GPUFreeMilli: gpus(300, 1000),
		GPUPods:      []fragmentation.Request{{MilliCPU: 100, MilliGPU: 700, GPUCount: 1}},
	}
	req := fragmentation.Request{MilliCPU: 100}

	got, err := score(node, req)

	if err != nil {
		t.Fatalf("score error = %v, want nil", err)
	}
	if got != 0 {
		t.Errorf("score = %d, want 0", got)
	}
}

func TestScore_AShareOfAGPUAndAWholeGPUAreDifferentKinds(t *testing.T) {
	node := fragmentation.NodeState{
		MilliCPUFree: 1000,
		GPUFreeMilli: gpus(0, 1000, 1000, 1000),
		GPUPods:      []fragmentation.Request{{MilliCPU: 100, MilliGPU: 1000, GPUCount: 1}},
	}
	req := fragmentation.Request{MilliCPU: 100, MilliGPU: 400, GPUCount: 1}

	got, err := score(node, req)

	if err != nil {
		t.Fatalf("score error = %v, want nil", err)
	}
	if got != 15 {
		t.Errorf("score = %d, want 15 (a Pod that asks for a share and one that asks for a whole GPU have different kinds, so the node holds only another kind: 25*(8000-3000)/8000 = 15)", got)
	}
}

func TestScore_ARequestForSeveralGPUsThatAsksForLessThanAWholeOneIsAnError(t *testing.T) {
	node := fragmentation.NodeState{MilliCPUFree: 1000, GPUFreeMilli: gpus(1000, 1000)}
	req := fragmentation.Request{MilliCPU: 100, MilliGPU: 400, GPUCount: 2}

	got, err := score(node, req)

	if err == nil {
		t.Errorf("score = %d, error = nil, want an error (the public implementation panics: such a Pod has no kind)", got)
	}
}

func TestScore_SharesOfDifferentSizeAreTheSameKind(t *testing.T) {
	node := fragmentation.NodeState{
		MilliCPUFree: 1000,
		GPUFreeMilli: gpus(600, 1000, 1000, 1000),
		GPUPods:      []fragmentation.Request{{MilliCPU: 100, MilliGPU: 400, GPUCount: 1}},
	}
	req := fragmentation.Request{MilliCPU: 100, MilliGPU: 900, GPUCount: 1}

	got, err := score(node, req)

	if err != nil {
		t.Fatalf("score error = %v, want nil", err)
	}
	if got != 88 {
		t.Errorf("score = %d, want 88 (both are shares of a GPU, so the node holds only the Pod's kind: 75 + 13)", got)
	}
}

func TestScore_TheShareOfGPUsInUseIsCutDownToAWholeNumberAfterTheMultiplication(t *testing.T) {
	node := fragmentation.NodeState{MilliCPUFree: 1000, GPUFreeMilli: gpus(1000, 1000, 1000, 968)}
	req := fragmentation.Request{MilliCPU: 100, MilliGPU: 400, GPUCount: 1}

	got, err := score(node, req)

	if err != nil {
		t.Fatalf("score error = %v, want nil", err)
	}
	if got != 37 {
		t.Errorf("score = %d, want 37 (25 for a node with no GPU Pod, plus 25*(8000-3968)/8000 = 12.6 cut down to 12)", got)
	}
}

func TestScore_ANodeWithMoreThanEightGPUsGetsAShareOfGPUsInUseBelowZeroCutTowardZero(t *testing.T) {
	free := make([]int64, 12)
	for i := range free {
		free[i] = 1000
	}
	node := fragmentation.NodeState{MilliCPUFree: 1000, GPUFreeMilli: free}
	req := fragmentation.Request{MilliCPU: 100, MilliGPU: 400, GPUCount: 1}

	got, err := score(node, req)

	if err != nil {
		t.Fatalf("score error = %v, want nil", err)
	}
	if got != 13 {
		t.Errorf("score = %d, want 13 (25 for a node with no GPU Pod, plus 25*(8000-12000)/8000 = -12.5 cut toward zero to -12)", got)
	}
}
