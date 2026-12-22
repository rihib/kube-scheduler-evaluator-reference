package alibabagpupacking

import (
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
)

func TestScore_CutsEachGPUsFreePercentageDownBeforeAddingThemUpLikeTheOriginalCodeDoes(t *testing.T) {
	for _, c := range []struct {
		name string
		node fragmentation.NodeState
		req  fragmentation.Request
		want int64
	}{
		{
			name: "three GPUs with 339 milli left are 33% each, 99 in all, and score 91 (adding 1017 milli first gives 101 and 90)",
			node: fragmentation.NodeState{MilliCPUFree: 1000, GPUFreeMilli: gpus(339, 339, 339, 600)},
			req:  fragmentation.Request{MilliCPU: 100, MilliGPU: 300, GPUCount: 3},
			want: 91,
		},
		{
			name: "one GPU with 95 milli left is 9% free and scores 100 (a float64 calculation cut down gives 99)",
			node: fragmentation.NodeState{MilliCPUFree: 1000, GPUFreeMilli: gpus(95, 600)},
			req:  fragmentation.Request{MilliCPU: 100, MilliGPU: 50, GPUCount: 1},
			want: 100,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := score(c.node, c.req)

			if err != nil {
				t.Fatalf("score error = %v, want nil", err)
			}
			if got != c.want {
				t.Errorf("score = %d, want %d", got, c.want)
			}
		})
	}
}
