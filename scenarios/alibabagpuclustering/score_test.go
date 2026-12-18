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

func TestScore_ANodeWhoseGPUPodsAllHaveThePodsOwnTagScoresSeventyFivePlusTheShareOfItsGPUsInUse(t *testing.T) {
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
		t.Errorf("score = %d, want 88 (75 for a node whose only tag is the Pod's, plus 25*(8000-3600)/8000 = 13)", got)
	}
}

func TestScore_ANodeWhoseGPUPodsIncludeThePodsOwnTagAndAnotherScoresFiftyPlusTheShareOfItsGPUsInUse(t *testing.T) {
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
		t.Errorf("score = %d, want 70 (50 for a node that holds the Pod's tag and another, plus 25*(8000-1600)/8000 = 20)", got)
	}
}

func TestScore_ANodeWhoseGPUPodsAllHaveOtherTagsScoresOnlyTheShareOfItsGPUsInUse(t *testing.T) {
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
		t.Errorf("score = %d, want 18 (no base for a node that holds only other tags, plus 25*(8000-2000)/8000 = 18)", got)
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

func TestScore_AShareOfAGPUAndAWholeGPUAreDifferentTags(t *testing.T) {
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
		t.Errorf("score = %d, want 15 (a Pod that asks for a share and one that asks for a whole GPU have different tags, so the node holds only another tag: 25*(8000-3000)/8000 = 15)", got)
	}
}

func TestScore_ARequestForSeveralGPUsThatAsksForLessThanAWholeOneIsAnError(t *testing.T) {
	node := fragmentation.NodeState{MilliCPUFree: 1000, GPUFreeMilli: gpus(1000, 1000)}
	req := fragmentation.Request{MilliCPU: 100, MilliGPU: 400, GPUCount: 2}

	got, err := score(node, req)

	if err == nil {
		t.Errorf("score = %d, error = nil, want an error (the public implementation panics: such a Pod has no tag)", got)
	}
}

func TestScore_SharesOfDifferentSizeAreTheSameTag(t *testing.T) {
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
		t.Errorf("score = %d, want 88 (both are shares of a GPU, so the node holds only the Pod's tag: 75 + 13)", got)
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
