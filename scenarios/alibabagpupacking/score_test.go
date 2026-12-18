package alibabagpupacking

import (
	"errors"
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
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

func TestScore_ARequestThatFitsInGPUsAlreadyInUseScoresHigherTheLessShareThoseGPUsHaveLeft(t *testing.T) {
	node := fragmentation.NodeState{MilliCPUFree: 1000, GPUFreeMilli: gpus(200, 1000, 1000, 500)}
	req := fragmentation.Request{MilliCPU: 100, MilliGPU: 200, GPUCount: 2}

	got, err := score(node, req)

	if err != nil {
		t.Fatalf("score error = %v, want nil", err)
	}
	if got != 93 {
		t.Errorf("score = %d, want 93 (the two GPUs with the least share left, 200 and 500 milli, are 20%% and 50%% free, 70 in all, and 100 - 70/10 is 93)", got)
	}
}

func TestScore_ARequestThatHasToTakeIdleGPUsOfANodeInUseScoresLowerTheMoreIdleGPUsItTakes(t *testing.T) {
	for _, c := range []struct {
		name string
		node fragmentation.NodeState
		req  fragmentation.Request
		want int64
	}{
		{
			name: "two idle GPUs taken score 48",
			node: fragmentation.NodeState{MilliCPUFree: 1000, GPUFreeMilli: gpus(200, 1000, 1000, 500)},
			req:  fragmentation.Request{MilliCPU: 100, MilliGPU: 1000, GPUCount: 2},
			want: 48,
		},
		{
			name: "one idle GPU taken beside a GPU in use scores 49",
			node: fragmentation.NodeState{MilliCPUFree: 1000, GPUFreeMilli: gpus(200, 1000, 700, 500)},
			req:  fragmentation.Request{MilliCPU: 100, MilliGPU: 600, GPUCount: 2},
			want: 49,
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

func TestScore_ACPUOnlyRequestScoresZeroOnEveryNode(t *testing.T) {
	req := fragmentation.Request{MilliCPU: 2000}
	for _, c := range []struct {
		name string
		node fragmentation.NodeState
	}{
		{"on a node whose GPUs are all idle", fragmentation.NodeState{MilliCPUFree: 8000, GPUFreeMilli: gpus(1000, 1000)}},
		{"on a node with a GPU in use", fragmentation.NodeState{MilliCPUFree: 8000, GPUFreeMilli: gpus(300, 1000)}},
		{"on a node with no GPU", fragmentation.NodeState{MilliCPUFree: 8000}},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := score(c.node, req)

			if err != nil {
				t.Fatalf("score error = %v, want nil", err)
			}
			if got != 0 {
				t.Errorf("score = %d, want 0", got)
			}
		})
	}
}

func TestScore_AScoreNeverFallsBelowTheFloorOfItsTierHoweverManyGPUsThereAre(t *testing.T) {
	for _, c := range []struct {
		name string
		node fragmentation.NodeState
		req  fragmentation.Request
		want int64
	}{
		{
			name: "20 idle GPUs score 20, not 33 - 20 = 13",
			node: fragmentation.NodeState{MilliCPUFree: 1000, GPUFreeMilli: idleGPUsOf(20)},
			req:  fragmentation.Request{MilliCPU: 100, MilliGPU: 1000, GPUCount: 1},
			want: 20,
		},
		{
			name: "18 idle GPUs taken beside a GPU in use score 33, not 50 - 18 = 32",
			node: fragmentation.NodeState{MilliCPUFree: 1000, GPUFreeMilli: append(gpus(300), idleGPUsOf(18)...)},
			req:  fragmentation.Request{MilliCPU: 100, MilliGPU: 1000, GPUCount: 18},
			want: 33,
		},
		{
			name: "six GPUs in use with 900 milli left each score 50, not 100 - 54 = 46",
			node: fragmentation.NodeState{MilliCPUFree: 1000, GPUFreeMilli: gpus(900, 900, 900, 900, 900, 900)},
			req:  fragmentation.Request{MilliCPU: 100, MilliGPU: 100, GPUCount: 6},
			want: 50,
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

func idleGPUsOf(n int) []int64 {
	idle := make([]int64, n)
	for i := range idle {
		idle[i] = 1000
	}
	return idle
}

func TestScore_ARequestTheNodeCannotHoldIsAnError(t *testing.T) {
	node := fragmentation.NodeState{MilliCPUFree: 1000, GPUFreeMilli: gpus(300, 500)}
	req := fragmentation.Request{MilliCPU: 100, MilliGPU: 600, GPUCount: 1}

	_, err := score(node, req)

	if !errors.Is(err, fgd.ErrDoesNotFit) {
		t.Errorf("score error = %v, want fgd.ErrDoesNotFit (no GPU of the node has 600 milli left)", err)
	}
}
