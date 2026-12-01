package fgd

import (
	"context"
	"testing"
)

// Unreserve が呼ばれるのは、Reserve が選んだ GPU の割り当てが捨てられるとき
// （後続の Reserve の失敗、binding cycle の失敗、置き直し）である。その Pod は
// もうそのノードの GPU を押さえていないので、次に組み立てるノードの状態では、
// その分が空きに戻っていなければならない（round3 レビューの test Must）。戻らな
// ければ、捨てられた割り当てがそのノードの GPU を永久に食いつぶす。
func TestUnreserve_StopsCountingTheAbandonedAllocation(t *testing.T) {
	pod := gpuPod("abandoned", "uid-abandoned", nil)
	pending := newPendingGPUAllocations()
	pending.set("node-0", pod.UID, []int{1}, 400)
	plugin := &gpuSharePlugin{pending: pending}

	plugin.Unreserve(context.Background(), nil, pod, "node-0")

	node, err := pending.nodeState(gpuNodeInfo("node-0", 2, pod))
	if err != nil {
		t.Fatalf("nodeState error = %v, want nil", err)
	}
	if free := gpuFree(t, node); free[0] != 1000 || free[1] != 1000 {
		t.Errorf("GPUFreeMilli = %v, want [1000 1000]: the abandoned 400 milli on GPU 1 is no longer held", free)
	}
}

// ほかの Pod の割り当ては、そのままである（表の鍵はノードと Pod の組）。
func TestUnreserve_LeavesAnotherPodsAllocationAlone(t *testing.T) {
	abandoned := gpuPod("abandoned", "uid-abandoned", nil)
	keeping := gpuPod("keeping", "uid-keeping", nil)
	pending := newPendingGPUAllocations()
	pending.set("node-0", abandoned.UID, []int{0}, 400)
	pending.set("node-0", keeping.UID, []int{1}, 400)
	plugin := &gpuSharePlugin{pending: pending}

	plugin.Unreserve(context.Background(), nil, abandoned, "node-0")

	node, err := pending.nodeState(gpuNodeInfo("node-0", 2, abandoned, keeping))
	if err != nil {
		t.Fatalf("nodeState error = %v, want nil", err)
	}
	if free := gpuFree(t, node); free[0] != 1000 || free[1] != 600 {
		t.Errorf("GPUFreeMilli = %v, want [1000 600]: only the abandoned pod's GPU 0 share was given back", free)
	}
}
