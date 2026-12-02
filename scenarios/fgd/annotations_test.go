package fgd

import (
	"strconv"
	"testing"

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

// alibabacloud.com/gpu-milli は 1〜1000 でなければならない（Request.MilliGPU の
// 不変条件）。0 や 1000 を超える値は、annotation を読む境界でエラーにする。
func TestRequestFromAnnotations_RejectsMilliGPUOutOfRange(t *testing.T) {
	for _, milli := range []string{"0", "1001", "-1"} {
		t.Run(milli, func(t *testing.T) {
			_, err := RequestFromAnnotations(containersWithCPU(1000), map[string]string{
				MilliAnnotationKey: milli,
			})
			if err == nil {
				t.Errorf("RequestFromAnnotations(gpu-milli=%q) = nil error, want an error (MilliGPU must be 1-1000)", milli)
			}
		})
	}
}

// 1〜1000 の範囲内なら、そのまま Request.MilliGPU になる。
func TestRequestFromAnnotations_AcceptsMilliGPUInRange(t *testing.T) {
	for _, milli := range []int64{1, 500, 1000} {
		req, err := RequestFromAnnotations(containersWithCPU(1000), map[string]string{
			MilliAnnotationKey: strconv.FormatInt(milli, 10),
		})
		if err != nil {
			t.Fatalf("RequestFromAnnotations(gpu-milli=%d) error = %v, want nil", milli, err)
		}
		if req.MilliGPU != milli || req.GPUCount != 1 {
			t.Errorf("RequestFromAnnotations(gpu-milli=%d) = %+v, want MilliGPU=%d GPUCount=1", milli, req, milli)
		}
	}
}

// Pod に GPU の型の annotation があれば Request.GPUType になり、無ければ空になる。
func TestRequestFromAnnotations_ReadsGPUTypeWhenThePodHasOne(t *testing.T) {
	typed, err := RequestFromAnnotations(containersWithCPU(1000), map[string]string{
		MilliAnnotationKey: "500",
		ModelAnnotationKey: "V100M32",
	})
	if err != nil {
		t.Fatalf("RequestFromAnnotations error = %v, want nil", err)
	}
	if typed.GPUType != "V100M32" {
		t.Errorf("GPUType = %q, want %q", typed.GPUType, "V100M32")
	}

	untyped, err := RequestFromAnnotations(containersWithCPU(1000), map[string]string{
		MilliAnnotationKey: "500",
	})
	if err != nil {
		t.Fatalf("RequestFromAnnotations error = %v, want nil", err)
	}
	if untyped.GPUType != "" {
		t.Errorf("GPUType = %q, want empty when the Pod names no model", untyped.GPUType)
	}
}

// -1 の "gpu-milli" のケースは ParseInt 自体は通るが、範囲検査（1〜1000）で
// 弾かれる。範囲外の値が ParseInt のエラーと混同されないことを確かめる。
func TestRequestFromAnnotations_RejectsMalformedMilliGPU(t *testing.T) {
	_, err := RequestFromAnnotations(containersWithCPU(1000), map[string]string{
		MilliAnnotationKey: "not-a-number",
	})
	if err == nil {
		t.Errorf("RequestFromAnnotations(gpu-milli=%q) = nil error, want an error", "not-a-number")
	}
}

// gpuNodeInfo builds the framework.NodeInfo a GPU node of gpuCount GPUs holding pods
// looks like to a plugin: the GPU count as the Allocatable scalar resource
// pendingGPUAllocations.nodeState reads (the input's node builder
// sets it the same way), plus enough CPU that the CPU side never decides a test's
// outcome.
func gpuNodeInfo(nodeName string, gpuCount int64, pods ...*v1.Pod) *framework.NodeInfo {
	nodeInfo := framework.NewNodeInfo(pods...)
	nodeInfo.SetNode(&v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: nodeName},
		Status: v1.NodeStatus{Allocatable: v1.ResourceList{
			v1.ResourceCPU:                      *resource.NewMilliQuantity(100000, resource.DecimalSI),
			v1.ResourceName(CountAnnotationKey): *resource.NewQuantity(gpuCount, resource.DecimalSI),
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

func gpuFree(t *testing.T, node NodeState) []int64 {
	t.Helper()
	if len(node.GPUFreeMilli) != 2 {
		t.Fatalf("GPUFreeMilli = %v, want one entry per GPU of a 2-GPU node", node.GPUFreeMilli)
	}
	return node.GPUFreeMilli
}

// kube-scheduler が assume しただけの Pod（まだ Bind が走っておらず、GPU の番号が
// 自分の annotation に見えない）の GPU の割り当ては、Reserve が記録した pending の
// 表から空きに引かれる。これが引かれないと、次の Pod が同じ空きを二重に割り当て
// られる（round1 レビューの correctness Must）。
func TestNodeState_CountsAPendingAllocationAgainstTheNodesFreeGPU(t *testing.T) {
	pod := gpuPod("assumed", "uid-assumed", nil)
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

// 同じ GPU 1 枚に複数の Pod が乗ったら（FGD の "GPU share"）、その GPU の空きは
// 乗っている分の合計だけ減る（round3 レビューの test Must: 合算が単体で一度も
// 確かめられていなかった）。
func TestNodeState_SumsTheAllocationsOfTwoPodsSharingOneGPU(t *testing.T) {
	small := gpuPod("small", "uid-small", map[string]string{
		IndexAnnotationKey: "0",
		MilliAnnotationKey: "300",
	})
	large := gpuPod("large", "uid-large", map[string]string{
		IndexAnnotationKey: "0",
		MilliAnnotationKey: "600",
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

// 合算は、割り当ての出どころが混ざっていても成り立つ。これが FGD の GPU 共有が
// 実際にたどる経路で、1 つ目の Pod は Bind 済みで annotation から、同じ GPU に
// 乗ろうとした 2 つ目はまだ assume だけで pending の表から読まれる。
func TestNodeState_SumsABoundAndAnAssumedPodSharingOneGPU(t *testing.T) {
	bound := gpuPod("bound", "uid-bound", map[string]string{
		IndexAnnotationKey: "0",
		MilliAnnotationKey: "300",
	})
	assumed := gpuPod("assumed", "uid-assumed", nil)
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

// その割り当ては、掃除をする側（Score・Reserve が使う settledNodeState）から何度
// 見ても引かれたままである。annotation に見える前に落とすと、その Pod の GPU の
// 割り当てが annotation にも表にも無い状態になり、次の Pod が同じ GPU を二重に
// 割り当てられる（round2 レビューの correctness Must の窓そのもの）。
func TestSettledNodeState_KeepsCountingAnAllocationThatIsNotYetOnThePodsAnnotation(t *testing.T) {
	pod := gpuPod("assumed", "uid-assumed", nil)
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

// Bind が書いた GPU の番号が Pod の annotation に見えたら、空きはその annotation
// から引かれ、代役だった pending の項目は二重には引かれない（round2 レビューの
// test Must: GPU 共有の読み戻しの経路）。表に古い番号（別の GPU）が残っていても、
// annotation が正である。
func TestSettledNodeState_CountsABoundPodsAllocationOnceOffItsAnnotation(t *testing.T) {
	pod := gpuPod("bound", "uid-bound", map[string]string{
		IndexAnnotationKey: "1",
		MilliAnnotationKey: "400",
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

// 1つのノードを掃除しても、ほかのノードの空きの見え方は変わらない（表の鍵は
// ノードと Pod の組で、同じ Pod が別のノードに置き直されることもある）。
func TestSettledNodeState_LeavesAnotherNodesAllocationsAlone(t *testing.T) {
	elsewhere := gpuPod("elsewhere", "uid-elsewhere", nil)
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

// ノードに GPU の型のラベルがあれば NodeState.GPUType になり、無ければ空になる。
// 型の付いた Pod が、型の付いたノードでは配置できないと見なされないために要る。
func TestNodeState_ReadsGPUTypeFromTheNodesLabel(t *testing.T) {
	typed := gpuNodeInfo("node-0", 2)
	typed.Node().Labels = map[string]string{ModelAnnotationKey: "V100M32"}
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
