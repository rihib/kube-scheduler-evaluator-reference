package alibabadotprod

import (
	"runtime"
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
)

func gpus(milli ...int64) []int64 { return milli }

func TestScore_TheSmallerTheDotProductOfWhatTheNodeHasLeftAndWhatThePodAsksForTheHigherTheScore(t *testing.T) {
	for _, c := range []struct {
		name string
		node fragmentation.NodeState
		req  fragmentation.Request
		want int64
	}{
		{
			name: "a CPU-only pod on a node with no GPUs scores by the CPU alone",
			node: fragmentation.NodeState{MilliCPUFree: 32000},
			req:  fragmentation.Request{MilliCPU: 2000},
			want: 99,
		},
		{
			name: "a pod that asks for a quarter of the CPU and all the GPU share of a full 128-core 8-GPU node scores 37",
			node: fragmentation.NodeState{MilliCPUFree: 128000, GPUFreeMilli: gpus(1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000)},
			req:  fragmentation.Request{MilliCPU: 32000, MilliGPU: 1000, GPUCount: 8},
			want: 37,
		},
		{
			name: "the GPU share a pod asks for is its share times the number of GPUs",
			node: fragmentation.NodeState{MilliCPUFree: 100000, GPUFreeMilli: gpus(1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000)},
			req:  fragmentation.Request{MilliCPU: 4000, MilliGPU: 500, GPUCount: 2},
			want: 92,
		},
		{
			name: "the GPU share is summed over the GPUs of the node, so how it is split between them does not show",
			node: fragmentation.NodeState{MilliCPUFree: 100000, GPUFreeMilli: gpus(500, 500, 500, 500, 500, 500, 500, 500, 500, 500, 500, 500, 500, 500, 500, 500)},
			req:  fragmentation.Request{MilliCPU: 4000, MilliGPU: 500, GPUCount: 2},
			want: 92,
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

func TestScore_DividesWhatTheNodeAndThePodHaveBeforeMultiplyingThemInTheOrderTheOriginalCodeDoes(t *testing.T) {
	node := fragmentation.NodeState{MilliCPUFree: 10000, GPUFreeMilli: gpus(7650)}
	req := fragmentation.Request{MilliCPU: 8000, MilliGPU: 6150, GPUCount: 1}

	got, err := score(node, req)

	if err != nil {
		t.Fatalf("score error = %v, want nil", err)
	}
	if got != 62 {
		t.Errorf("score = %d, want 62 (the order of the original float64 calculation; 100*(1 - (10000*8000/128000² + 7650*6150/8000²)/2) written in another order gives 63)", got)
	}
}

func TestScore_LeavesTheCompilerToFuseTheMultiplyAndTheAddLikeTheOriginalCodeIsCompiled(t *testing.T) {
	if runtime.GOARCH != "arm64" {
		t.Skip("the score of this node differs between architectures: only arm64 fuses the multiply and the add the way the original simulator was run")
	}
	node := fragmentation.NodeState{MilliCPUFree: 76500, GPUFreeMilli: gpus(7850)}
	req := fragmentation.Request{MilliCPU: 32000, MilliGPU: 7750, GPUCount: 1}

	got, err := score(node, req)

	if err != nil {
		t.Fatalf("score error = %v, want nil", err)
	}
	if got != 45 {
		t.Errorf("score = %d, want 45 (arm64 rounds n1*p1 + ip once; without fusing it is 44)", got)
	}
}
func TestScore_ScoresByTheDotProductWhenTheNodeHasExactlyTheCPUThePodAsksFor(t *testing.T) {
	node := fragmentation.NodeState{MilliCPUFree: 4000, GPUFreeMilli: gpus(1000)}
	req := fragmentation.Request{MilliCPU: 4000, MilliGPU: 1000, GPUCount: 1}

	got, err := score(node, req)

	if err != nil {
		t.Fatalf("score error = %v, want nil", err)
	}
	if got != 99 {
		t.Errorf("score = %d, want 99 (100*(1 - (4000*4000/128000² + 1000*1000/8000²)/2) = 99.17, not the 0 of a node with too little CPU)", got)
	}
}

func TestScore_IsZeroWhenTheNodeHasLessCPUThanThePodAsksFor(t *testing.T) {
	node := fragmentation.NodeState{MilliCPUFree: 1000, GPUFreeMilli: gpus(1000)}
	req := fragmentation.Request{MilliCPU: 2000, MilliGPU: 500, GPUCount: 1}

	got, err := score(node, req)

	if err != nil {
		t.Fatalf("score error = %v, want nil", err)
	}
	if got != 0 {
		t.Errorf("score = %d, want 0", got)
	}
}

func TestScore_IsNegativeForANodeFarLargerThanTheLargestNodeTheScoreIsSizedFor(t *testing.T) {
	node := fragmentation.NodeState{MilliCPUFree: 512000, GPUFreeMilli: gpus(1000)}
	req := fragmentation.Request{MilliCPU: 400000, MilliGPU: 1000, GPUCount: 1}

	got, err := score(node, req)

	if err != nil {
		t.Fatalf("score error = %v, want nil", err)
	}
	// FIXME: pins the original code's behavior on a node larger than 128 cores and 8 GPUs: the dot product exceeds 2, the score is below 0, and kube-scheduler refuses a score outside [0, 100], so a run on such nodes never finishes. The original simulator has no normalization either; BestFit has one.
	if got != -525 {
		t.Errorf("score = %d, want -525 (100*(1 - (4*3.125 + 0.125*0.125)/2) truncated toward zero)", got)
	}
}
