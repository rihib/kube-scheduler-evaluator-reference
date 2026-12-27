package fgd

import (
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
	"strconv"
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

func containersWithCPU(milliCPU int64) []v1.Container {
	return []v1.Container{
		{
			Resources: v1.ResourceRequirements{
				Requests: v1.ResourceList{
					v1.ResourceCPU: *resource.NewMilliQuantity(milliCPU, resource.DecimalSI),
				},
			},
		},
	}
}

func TestRequestFromAnnotations_RejectsMilliGPUOutOfRange(t *testing.T) {
	for _, milli := range []string{"0", "1001", "-1"} {
		t.Run(milli, func(t *testing.T) {
			_, err := RequestFromAnnotations(containersWithCPU(1000), map[string]string{
				alibaba.MilliKey: milli,
			})
			if err == nil {
				t.Errorf("RequestFromAnnotations(gpu-milli=%q) = nil error, want an error (MilliGPU must be 1-1000)", milli)
			}
		})
	}
}

func TestRequestFromAnnotations_AcceptsMilliGPUInRange(t *testing.T) {
	for _, milli := range []int64{1, 500, 1000} {
		req, err := RequestFromAnnotations(containersWithCPU(1000), map[string]string{
			alibaba.MilliKey: strconv.FormatInt(milli, 10),
		})
		if err != nil {
			t.Fatalf("RequestFromAnnotations(gpu-milli=%d) error = %v, want nil", milli, err)
		}
		if req.MilliGPU != milli || req.GPUCount != 1 {
			t.Errorf("RequestFromAnnotations(gpu-milli=%d) = %+v, want MilliGPU=%d GPUCount=1", milli, req, milli)
		}
	}
}

func TestRequestFromAnnotations_ReadsGPUTypeWhenThePodHasOne(t *testing.T) {
	typed, err := RequestFromAnnotations(containersWithCPU(1000), map[string]string{
		alibaba.MilliKey: "500",
		alibaba.ModelKey: "V100M32",
	})
	if err != nil {
		t.Fatalf("RequestFromAnnotations error = %v, want nil", err)
	}
	if typed.GPUType != "V100M32" {
		t.Errorf("GPUType = %q, want %q", typed.GPUType, "V100M32")
	}

	untyped, err := RequestFromAnnotations(containersWithCPU(1000), map[string]string{
		alibaba.MilliKey: "500",
	})
	if err != nil {
		t.Fatalf("RequestFromAnnotations error = %v, want nil", err)
	}
	if untyped.GPUType != "" {
		t.Errorf("GPUType = %q, want empty when the Pod names no model", untyped.GPUType)
	}
}

func TestRequestFromAnnotations_RejectsMalformedMilliGPU(t *testing.T) {
	_, err := RequestFromAnnotations(containersWithCPU(1000), map[string]string{
		alibaba.MilliKey: "not-a-number",
	})
	if err == nil {
		t.Errorf("RequestFromAnnotations(gpu-milli=%q) = nil error, want an error", "not-a-number")
	}
}

func gpuNodeInfo(nodeName string, gpuCount int64, pods ...*v1.Pod) *framework.NodeInfo {
	nodeInfo := framework.NewNodeInfo(pods...)
	nodeInfo.SetNode(&v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: nodeName, Annotations: map[string]string{alibaba.CountKey: strconv.FormatInt(gpuCount, 10)}},
		Status: v1.NodeStatus{Allocatable: v1.ResourceList{
			v1.ResourceCPU: *resource.NewMilliQuantity(100000, resource.DecimalSI),
		}},
	})
	return nodeInfo
}

func gpuPod(name string, uid types.UID, annotations map[string]string) *v1.Pod {
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name, UID: uid, Annotations: annotations},
		Spec:       v1.PodSpec{Containers: containersWithCPU(1000)},
	}
}

func gpuFree(t *testing.T, node fragmentation.NodeState) []int64 {
	t.Helper()
	if len(node.GPUFreeMilli) != 2 {
		t.Fatalf("GPUFreeMilli = %v, want one entry per GPU of a 2-GPU node", node.GPUFreeMilli)
	}
	return node.GPUFreeMilli
}

func TestNodeState_CountsAPendingAllocationAgainstTheNodesFreeGPU(t *testing.T) {
	pod := gpuPod("assumed", "uid-assumed", map[string]string{alibaba.MilliKey: "400"})
	pending := newPendingGPUAllocations()
	pending.set("node-0", pod.UID, []int{1}, 400)

	node, err := pending.nodeState(gpuNodeInfo("node-0", 2, pod))
	if err != nil {
		t.Fatalf("nodeState error = %v, want nil", err)
	}
	if free := gpuFree(t, node); free[0] != 1000 || free[1] != 600 {
		t.Errorf("GPUFreeMilli = %v, want [1000 600] (the pending 400 milli on GPU 1 is already spoken for)", free)
	}
}

func TestNodeState_SumsTheAllocationsOfTwoPodsSharingOneGPU(t *testing.T) {
	small := gpuPod("small", "uid-small", map[string]string{
		alibaba.IndexKey: "0",
		alibaba.MilliKey: "300",
	})
	large := gpuPod("large", "uid-large", map[string]string{
		alibaba.IndexKey: "0",
		alibaba.MilliKey: "600",
	})
	pending := newPendingGPUAllocations()

	node, err := pending.nodeState(gpuNodeInfo("node-0", 2, small, large))
	if err != nil {
		t.Fatalf("nodeState error = %v, want nil", err)
	}
	if free := gpuFree(t, node); free[0] != 100 || free[1] != 1000 {
		t.Errorf("GPUFreeMilli = %v, want [100 1000] (300 + 600 milli taken on GPU 0)", free)
	}
}

func TestNodeState_SumsABoundAndAnAssumedPodSharingOneGPU(t *testing.T) {
	bound := gpuPod("bound", "uid-bound", map[string]string{
		alibaba.IndexKey: "0",
		alibaba.MilliKey: "300",
	})
	assumed := gpuPod("assumed", "uid-assumed", map[string]string{alibaba.MilliKey: "600"})
	pending := newPendingGPUAllocations()
	pending.set("node-0", assumed.UID, []int{0}, 600)

	node, err := pending.nodeState(gpuNodeInfo("node-0", 2, bound, assumed))
	if err != nil {
		t.Fatalf("nodeState error = %v, want nil", err)
	}
	if free := gpuFree(t, node); free[0] != 100 || free[1] != 1000 {
		t.Errorf("GPUFreeMilli = %v, want [100 1000] (300 milli off an annotation plus 600 pending, both on GPU 0)", free)
	}
}

func TestSettledNodeState_KeepsCountingAnAllocationThatIsNotYetOnThePodsAnnotation(t *testing.T) {
	pod := gpuPod("assumed", "uid-assumed", map[string]string{alibaba.MilliKey: "400"})
	pending := newPendingGPUAllocations()
	pending.set("node-0", pod.UID, []int{1}, 400)

	if _, err := pending.settledNodeState(gpuNodeInfo("node-0", 2, pod)); err != nil {
		t.Fatalf("settledNodeState error = %v, want nil", err)
	}
	node, err := pending.settledNodeState(gpuNodeInfo("node-0", 2, pod))
	if err != nil {
		t.Fatalf("settledNodeState error = %v, want nil", err)
	}
	if free := gpuFree(t, node); free[0] != 1000 || free[1] != 600 {
		t.Errorf("GPUFreeMilli = %v on the second look, want [1000 600]: the pod's 400 milli on GPU 1 is still the only thing speaking for it", free)
	}
}

func TestSettledNodeState_CountsABoundPodsAllocationOnceOffItsAnnotation(t *testing.T) {
	pod := gpuPod("bound", "uid-bound", map[string]string{
		alibaba.IndexKey: "1",
		alibaba.MilliKey: "400",
	})
	pending := newPendingGPUAllocations()
	pending.set("node-0", pod.UID, []int{0}, 400)

	node, err := pending.settledNodeState(gpuNodeInfo("node-0", 2, pod))
	if err != nil {
		t.Fatalf("settledNodeState error = %v, want nil", err)
	}
	if free := gpuFree(t, node); free[0] != 1000 || free[1] != 600 {
		t.Errorf("GPUFreeMilli = %v, want [1000 600] (the pod's 400 milli counted once, off its own annotation)", free)
	}
}

func TestSettledNodeState_LeavesAnotherNodesAllocationsAlone(t *testing.T) {
	elsewhere := gpuPod("elsewhere", "uid-elsewhere", map[string]string{alibaba.MilliKey: "400"})
	pending := newPendingGPUAllocations()
	pending.set("node-1", elsewhere.UID, []int{1}, 400)

	if _, err := pending.settledNodeState(gpuNodeInfo("node-0", 2)); err != nil {
		t.Fatalf("settledNodeState error = %v, want nil", err)
	}
	node, err := pending.settledNodeState(gpuNodeInfo("node-1", 2, elsewhere))
	if err != nil {
		t.Fatalf("settledNodeState error = %v, want nil", err)
	}
	if free := gpuFree(t, node); free[0] != 1000 || free[1] != 600 {
		t.Errorf("node-1's GPUFreeMilli = %v, want [1000 600]: settling node-0 says nothing about node-1", free)
	}
}

func TestNodeState_ReadsGPUTypeFromTheNodesLabel(t *testing.T) {
	typed := gpuNodeInfo("node-0", 2)
	typed.Node().Labels = map[string]string{alibaba.ModelKey: "V100M32"}
	untyped := gpuNodeInfo("node-1", 2)

	typedState, err := newPendingGPUAllocations().nodeState(typed)
	if err != nil {
		t.Fatalf("nodeState error = %v, want nil", err)
	}
	untypedState, err := newPendingGPUAllocations().nodeState(untyped)
	if err != nil {
		t.Fatalf("nodeState error = %v, want nil", err)
	}

	if typedState.GPUType != "V100M32" {
		t.Errorf("GPUType = %q, want %q", typedState.GPUType, "V100M32")
	}
	if untypedState.GPUType != "" {
		t.Errorf("GPUType = %q, want empty when the node names no model", untypedState.GPUType)
	}
}

func TestNodeState_ASecondLookAtAnUnchangedNodeCostsTheSameHoweverManyPodsItHas(t *testing.T) {
	allocationsOfASecondLook := func(podCount int) float64 {
		var pods []*v1.Pod
		for i := range podCount {
			name := "gpu-" + strconv.Itoa(i)
			pods = append(pods,
				gpuPod(name, types.UID(name), map[string]string{alibaba.IndexKey: "0", alibaba.MilliKey: "10"}),
				gpuPod("cpu-"+name, types.UID("cpu-"+name), nil),
			)
		}
		pending := newPendingGPUAllocations()
		nodeInfo := gpuNodeInfo("node-0", 2, pods...)
		return testing.AllocsPerRun(100, func() {
			if _, err := pending.nodeState(nodeInfo); err != nil {
				t.Fatalf("nodeState error = %v, want nil", err)
			}
		})
	}

	few, many := allocationsOfASecondLook(1), allocationsOfASecondLook(20)

	if many != few {
		t.Errorf("looking again at an unchanged node made %v allocations with 40 pods and %v with 2, want the same number", many, few)
	}
}

func TestNodeState_SeesAPodAddedToANodeItHasAlreadyLookedAt(t *testing.T) {
	pending := newPendingGPUAllocations()
	nodeInfo := gpuNodeInfo("node-0", 2)
	if _, err := pending.nodeState(nodeInfo); err != nil {
		t.Fatalf("nodeState error = %v, want nil", err)
	}

	nodeInfo.AddPod(gpuPod("bound", "uid-bound", map[string]string{alibaba.IndexKey: "1", alibaba.MilliKey: "400"}))

	node, err := pending.nodeState(nodeInfo)
	if err != nil {
		t.Fatalf("nodeState error = %v, want nil", err)
	}
	if free := gpuFree(t, node); free[0] != 1000 || free[1] != 600 {
		t.Errorf("GPUFreeMilli = %v, want [1000 600] (the pod added after the first look takes 400 milli of GPU 1)", free)
	}
}

func TestNodeState_SeesAnAllocationMadeAfterItLookedAtANodeWithTheAssumedPod(t *testing.T) {
	pod := gpuPod("assumed", "uid-assumed", map[string]string{alibaba.MilliKey: "400"})
	pending := newPendingGPUAllocations()
	nodeInfo := gpuNodeInfo("node-0", 2, pod)
	if _, err := pending.nodeState(nodeInfo); err != nil {
		t.Fatalf("nodeState error = %v, want nil", err)
	}

	pending.set("node-0", pod.UID, []int{1}, 400)

	node, err := pending.nodeState(nodeInfo)
	if err != nil {
		t.Fatalf("nodeState error = %v, want nil", err)
	}
	if free := gpuFree(t, node); free[0] != 1000 || free[1] != 600 {
		t.Errorf("GPUFreeMilli = %v, want [1000 600] (the pending 400 milli on GPU 1 is already spoken for)", free)
	}
}
