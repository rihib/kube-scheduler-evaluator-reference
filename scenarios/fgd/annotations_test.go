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
// nodeStateFromNodeInfo reads (scenarios/clusterdata's buildInputVersionNode sets it
// the same way), plus enough CPU that the CPU side never decides a test's outcome.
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

// kube-scheduler が assume しただけの Pod（まだ Bind が走っておらず、GPU の番号が
// 自分の annotation に見えない）の GPU の割り当ては、Reserve が記録した pending の
// 表から空きに反映される。これが反映されないと、次の Pod が同じ空きを二重に割り
// 当てられる（round1 レビューの correctness Must）。
func TestNodeStateFromNodeInfo_CountsAPendingAllocationAgainstTheNodesFreeGPU(t *testing.T) {
	pod := gpuPod("assumed", "uid-assumed", nil)
	pending := newPendingGPUAllocations()
	pending.set("node-0", pod.UID, []int{1}, 400)

	node, err := nodeStateFromNodeInfo(gpuNodeInfo("node-0", 2, pod), pending)
	if err != nil {
		t.Fatalf("nodeStateFromNodeInfo error = %v, want nil", err)
	}
	if want := []int64{1000, 600}; node.GPUFreeMilli[0] != want[0] || node.GPUFreeMilli[1] != want[1] {
		t.Errorf("GPUFreeMilli = %v, want %v (the pending 400 milli on GPU 1 is already spoken for)", node.GPUFreeMilli, want)
	}
}

// Bind が書いた GPU の番号が Pod の annotation に見えたら、その Pod の pending の
// 項目は落ちる（round2 レビューの test Must）。pending は annotation が見えるまでの
// 代役なので、見えた時点より前に落とすと二重割り当ての窓が開き、落とさないままだと
// 表が実行時間に比例して育ち続ける。
func TestSettlePendingAllocations_DropsAnAllocationOnceItIsVisibleOnThePodsAnnotation(t *testing.T) {
	pod := gpuPod("bound", "uid-bound", map[string]string{
		IndexAnnotationKey: "1",
		MilliAnnotationKey: "400",
	})
	pending := newPendingGPUAllocations()
	pending.set("node-0", pod.UID, []int{1}, 400)

	settlePendingAllocations(gpuNodeInfo("node-0", 2, pod), pending)

	if _, ok := pending.get("node-0", pod.UID); ok {
		t.Errorf("pending still holds an entry for %s, want it dropped now that its GPU index is on the pod's own annotation", pod.UID)
	}
}

// ノードに居なくなった Pod（完了して消えた、ほかのノードに置き直された）の
// pending の項目も落ちる（round2 レビューの test Must）。Bind の直後に消す PostBind
// を外した代わりに、この掃除が表の大きさを「今そのノードに居る Pod」に抑える。
func TestSettlePendingAllocations_DropsAnAllocationForAPodThatLeftTheNode(t *testing.T) {
	staying := gpuPod("staying", "uid-staying", nil)
	pending := newPendingGPUAllocations()
	pending.set("node-0", staying.UID, []int{0}, 400)
	pending.set("node-0", "uid-gone", []int{1}, 400)

	settlePendingAllocations(gpuNodeInfo("node-0", 2, staying), pending)

	if _, ok := pending.get("node-0", "uid-gone"); ok {
		t.Errorf("pending still holds an entry for uid-gone, want it dropped: that pod is no longer on node-0")
	}
}

// 逆に、まだ GPU の番号が自分の annotation に見えない assume 済みの Pod の項目は
// 残す。ここで落とすと、その Pod の GPU の割り当てが annotation にも pending にも
// 無い状態になり、次の Pod が同じ GPU を二重に割り当てられる（round2 レビューの
// correctness Must の窓そのもの）。
func TestSettlePendingAllocations_KeepsAnAllocationThatIsNotYetOnThePodsAnnotation(t *testing.T) {
	pod := gpuPod("assumed", "uid-assumed", nil)
	pending := newPendingGPUAllocations()
	pending.set("node-0", pod.UID, []int{1}, 400)

	settlePendingAllocations(gpuNodeInfo("node-0", 2, pod), pending)

	if _, ok := pending.get("node-0", pod.UID); !ok {
		t.Errorf("pending no longer holds an entry for %s, want it kept: its GPU index is not on the pod's own annotation yet", pod.UID)
	}
}

// ほかのノードの項目は、その掃除では落とさない（鍵はノードと Pod の組で、同じ
// Pod が別のノードに置き直されることもある）。
func TestSettlePendingAllocations_LeavesAnotherNodesAllocationsAlone(t *testing.T) {
	pending := newPendingGPUAllocations()
	pending.set("node-1", "uid-elsewhere", []int{0}, 400)

	settlePendingAllocations(gpuNodeInfo("node-0", 2), pending)

	if _, ok := pending.get("node-1", "uid-elsewhere"); !ok {
		t.Error("pending no longer holds node-1's entry, want it kept: settling node-0 says nothing about node-1")
	}
}
