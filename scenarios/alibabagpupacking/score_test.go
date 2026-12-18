package alibabagpupacking

import (
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
)

func gpus(milli ...int64) []int64 { return milli }

func TestScore_ANodeWhoseGPUsAreAllIdleScoresLowerTheMoreGPUsItHas(t *testing.T) {
	req := fragmentation.Request{MilliCPU: 100, MilliGPU: 1000, GPUCount: 2}
	for _, c := range []struct {
		name string
		node fragmentation.NodeState
		want int64
	}{
		{"4 idle GPUs score 29", fragmentation.NodeState{MilliCPUFree: 1000, GPUFreeMilli: gpus(1000, 1000, 1000, 1000)}, 29},
		{"8 idle GPUs score 25", fragmentation.NodeState{MilliCPUFree: 1000, GPUFreeMilli: gpus(1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000)}, 25},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := score(c.node, req)

			if err != nil {
				t.Fatalf("score error = %v, want nil", err)
			}
			if got != c.want {
				t.Errorf("score = %d, want %d", got, c.want)
			}
		})
	}
}
