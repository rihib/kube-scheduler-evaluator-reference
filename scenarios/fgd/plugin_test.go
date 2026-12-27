package fgd

import (
	"context"
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
)

func TestUnreserve_StopsCountingTheAbandonedAllocation(t *testing.T) {
	pod := gpuPod("abandoned", "uid-abandoned", map[string]string{alibaba.MilliKey: "400"})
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

func TestUnreserve_LeavesAnotherPodsAllocationAlone(t *testing.T) {
	abandoned := gpuPod("abandoned", "uid-abandoned", map[string]string{alibaba.MilliKey: "400"})
	keeping := gpuPod("keeping", "uid-keeping", map[string]string{alibaba.MilliKey: "400"})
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
