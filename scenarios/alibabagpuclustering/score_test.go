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
