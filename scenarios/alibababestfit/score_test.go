package alibababestfit

import (
	"errors"
	"reflect"
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
)

func gpus(milli ...int64) []int64 { return milli }

func TestScore_TheLessResourceALargerNodeLeavesAfterThePodTheHigherTheScore(t *testing.T) {
	for _, c := range []struct {
		name string
		node fragmentation.NodeState
		req  fragmentation.Request
		want int64
	}{
		{
			name: "a pod that takes all the CPU and all the GPU share a node has left scores 100",
			node: fragmentation.NodeState{MilliCPUFree: 1000, GPUFreeMilli: gpus(1000)},
			req:  fragmentation.Request{MilliCPU: 1000, MilliGPU: 1000, GPUCount: 1},
			want: 100,
		},
		{
			name: "a pod that leaves a full 128-core 8-GPU node nearly as it was scores 0",
			node: fragmentation.NodeState{MilliCPUFree: 127500 + 500, GPUFreeMilli: gpus(1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000)},
			req:  fragmentation.Request{MilliCPU: 500},
			want: 0,
		},
		{
			name: "a CPU-only pod still counts the GPU share the node has left",
			node: fragmentation.NodeState{MilliCPUFree: 32000, GPUFreeMilli: gpus(1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000)},
			req:  fragmentation.Request{MilliCPU: 2000},
			want: 38,
		},
		{
			name: "a CPU-only pod on a node without GPUs scores by the CPU alone",
			node: fragmentation.NodeState{MilliCPUFree: 32000},
			req:  fragmentation.Request{MilliCPU: 2000},
			want: 88,
		},
		{
			name: "the GPU share a pod asks for is its share times the number of GPUs",
			node: fragmentation.NodeState{MilliCPUFree: 8000, GPUFreeMilli: gpus(1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000)},
			req:  fragmentation.Request{MilliCPU: 4000, MilliGPU: 1000, GPUCount: 2},
			want: 60,
		},
		{
			name: "the GPU share is summed over the GPUs of the node, so how it is split between them does not show",
			node: fragmentation.NodeState{MilliCPUFree: 8000, GPUFreeMilli: gpus(500, 500, 500, 500, 500, 500)},
			req:  fragmentation.Request{MilliCPU: 4000, MilliGPU: 500, GPUCount: 1},
			want: 82,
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

func TestScore_AddsTheCPUTermBeforeTheGPUTermInTheOrderTheOriginalCodeDoes(t *testing.T) {
	node := fragmentation.NodeState{MilliCPUFree: 16500, GPUFreeMilli: gpus(1000, 1000, 1000, 1000, 1000, 1000, 1000, 800)}
	req := fragmentation.Request{MilliCPU: 500}

	got, err := score(node, req)

	if err != nil {
		t.Fatalf("score error = %v, want nil", err)
	}
	if got != 44 {
		t.Errorf("score = %d, want 44 (the order of the original float64 calculation; 100*(1 - 0.5*16000/128000 - 0.5*7800/8000) written in another order gives 45)", got)
	}
}

func TestScore_ErrorsWhenTheNodeHasLessCPUOrLessGPUShareThanThePodAsksFor(t *testing.T) {
	for _, c := range []struct {
		name string
		node fragmentation.NodeState
		req  fragmentation.Request
	}{
		{
			name: "less CPU",
			node: fragmentation.NodeState{MilliCPUFree: 1000, GPUFreeMilli: gpus(1000)},
			req:  fragmentation.Request{MilliCPU: 2000, MilliGPU: 500, GPUCount: 1},
		},
		{
			name: "less GPU share",
			node: fragmentation.NodeState{MilliCPUFree: 4000, GPUFreeMilli: gpus(300)},
			req:  fragmentation.Request{MilliCPU: 2000, MilliGPU: 500, GPUCount: 1},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := score(c.node, c.req)

			if !errors.Is(err, fgd.ErrDoesNotFit) {
				t.Errorf("score error = %v, want fgd.ErrDoesNotFit", err)
			}
		})
	}
}

func TestNormalize_StretchesTheLowestAndHighestScoresToZeroAndOneHundred(t *testing.T) {
	scores := []int64{-99, -53, -80}

	normalize(scores)

	want := []int64{0, 100, 41}
	if !reflect.DeepEqual(scores, want) {
		t.Errorf("scores = %v, want %v ((s - lowest) * 100 / (highest - lowest), truncated: 19*100/46 = 41)", scores, want)
	}
}

func TestNormalize_GivesEveryNodeZeroWhenAllScoresAreEqual(t *testing.T) {
	scores := []int64{40, 40, 40}

	normalize(scores)

	want := []int64{0, 0, 0}
	if !reflect.DeepEqual(scores, want) {
		t.Errorf("scores = %v, want %v", scores, want)
	}
}
