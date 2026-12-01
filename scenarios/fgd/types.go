// Package fgd ports FGD (Fragmentation Gradient Descent)'s score plugin, its
// fragmentation calculation, and the GPU-sharing Filter/Reserve plugins from the public
// implementation hkust-adsl/kubernetes-scheduler-simulator (units/U05.md "FGD の移植")
// to the evaluator's version of Kubernetes. The public implementation targets a modified
// Kubernetes 1.20.5; this package reproduces its math (verified against
// pkg/utils/frag.go, pkg/simulator/plugin/fgd_score.go and pkg/type/resource.go) for the
// evaluator's kube-scheduler 1.32 scheduler framework.
package fgd

// gpuCapacityMilli is the capacity of one GPU, in the same unit as Request.MilliGPU
// and NodeState.GPUFreeMilli (decisions.md "1 枚の容量は 1000 milli とする", the same
// value evaluator's pod.go uses).
const gpuCapacityMilli = 1000

// Request is one Pod's resource request, as FGD's score and fragmentation
// calculations see it: CPU plus, if the Pod asks for a GPU, the share of one GPU it
// wants (MilliGPU, 1-1000), how many GPUs it wants (GPUCount), and which GPU model it is
// constrained to (GPUType, "" if unconstrained). A request with GPUCount 0 asks for no
// GPU at all (decisions.md "CPU だけの Pod も含める").
//
// Request is also the key FGD's distribution groups Pods by (Implementation Decisions
// "クラスの区別は (CPU, 1 枚あたりの GPU の割合, GPU の枚数, GPU の型) とし、メモリは
// 含めない"): two Pods with the same Request are the same class.
type Request struct {
	MilliCPU int64
	MilliGPU int64  // 1-1000, the share of one GPU; 0 if GPUCount is 0
	GPUCount int    // the number of GPUs requested; 0 means no GPU
	GPUType  string // "" if unconstrained to any particular GPU model
}

// NodeState is the slice of a Node's state FGD's fragmentation calculation and GPU
// selection need: its free CPU, which GPU model it has (for GPUType matching; "" if it
// has no GPU or the experiment does not constrain by model), and the free share of each
// of its GPUs, in index order.
type NodeState struct {
	MilliCPUFree int64
	GPUType      string
	GPUFreeMilli []int64 // in GPU index order; GPUFreeMilli[i] is GPU i's free share, 0-1000
}

// ClassWeight is one class of FGD's arrival task distribution (BuildDistribution): a
// Request shared by every Pod of this class, and the class's share of the distribution
// (Weight), which sums to 1 across a Distribution.
type ClassWeight struct {
	Request Request
	Weight  float64
}

// Distribution is FGD's arrival task distribution (Implementation Decisions "到着する
// タスクの分布"): the classes of Pod request that together cover at least 95% of the
// Pods a run submits, built once per run by BuildDistribution.
type Distribution []ClassWeight
