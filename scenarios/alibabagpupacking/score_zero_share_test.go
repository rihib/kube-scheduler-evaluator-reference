package alibabagpupacking

import (
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
)

func TestScore_ARequestForGPUsThatAsksForNoShareOfThemScoresZero(t *testing.T) {
	node := fragmentation.NodeState{MilliCPUFree: 8000, GPUFreeMilli: gpus(300, 1000)}
	req := fragmentation.Request{MilliCPU: 2000, GPUCount: 1}

	got, err := score(node, req)

	if err != nil {
		t.Fatalf("score error = %v, want nil", err)
	}
	if got != 0 {
		t.Errorf("score = %d, want 0 (the request asks for 0 milli of a GPU)", got)
	}
}
