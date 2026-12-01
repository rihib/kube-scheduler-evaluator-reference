package main

import (
	"strings"
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition/adaptertest"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func nodeOfDevices(adapterAnnotations map[string]string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n", Annotations: adapterAnnotations}}
}

func podOfDevices(annotations map[string]string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "p", Annotations: annotations}}
}

func detailOfCount(t *testing.T, n int) definition.RequestDetail {
	t.Helper()
	d, err := definition.NewRequestDetail(n)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// The two adapters of this experiment keep the promises the evaluator relies on, though
// they write devices in a way different from the Alibaba adapter's.
func TestDeviceAdapters_KeepTheEvaluatorsPromisesOfAnAdapter(t *testing.T) {
	adaptertest.Check(t, gpuAdapter,
		adaptertest.Case{
			Node:       nodeOfDevices(map[string]string{gpuNodeKey: "4"}),
			Pod:        podOfDevices(map[string]string{gpuRequestKey: "2"}),
			Allocation: definition.NewResources(map[string]int64{"gpu#1": 1, "gpu#3": 1}),
		})
	adaptertest.Check(t, fpgaAdapter,
		adaptertest.Case{
			Node:       nodeOfDevices(map[string]string{fpgaNodeKey: "2"}),
			Pod:        podOfDevices(map[string]string{fpgaRequestKey: "1"}),
			Allocation: definition.NewResources(map[string]int64{"fpga#0": 1}),
		})
}

func TestDeviceAdapters_ReadEachKindsOwnKeysFromTheNode(t *testing.T) {
	node := nodeOfDevices(map[string]string{gpuNodeKey: "2", fpgaNodeKey: "3"})

	gpus, err := gpuAdapter.NodeKeys(node)
	if err != nil {
		t.Fatalf("gpu NodeKeys: %v", err)
	}
	fpgas, err := fpgaAdapter.NodeKeys(node)
	if err != nil {
		t.Fatalf("fpga NodeKeys: %v", err)
	}
	if want := definition.NewResources(map[string]int64{"gpu#0": 1, "gpu#1": 1}); gpus != want {
		t.Errorf("gpu NodeKeys = %v, want %v", gpus, want)
	}
	if want := definition.NewResources(map[string]int64{"fpga#0": 1, "fpga#1": 1, "fpga#2": 1}); fpgas != want {
		t.Errorf("fpga NodeKeys = %v, want %v", fpgas, want)
	}
}

func TestDeviceAdapters_ReadTheNumberOfDevicesAPodAsksFor(t *testing.T) {
	got, err := gpuAdapter.RequestDetail(podOfDevices(map[string]string{gpuRequestKey: "2"}))
	if err != nil {
		t.Fatalf("RequestDetail: %v", err)
	}
	if want := detailOfCount(t, 2); got != want {
		t.Errorf("RequestDetail = %s, want %s", got.JSON(), want.JSON())
	}
	none, err := gpuAdapter.RequestDetail(podOfDevices(map[string]string{fpgaRequestKey: "1"}))
	if err != nil || !none.IsZero() {
		t.Errorf("RequestDetail of a Pod that asks only for an FPGA = %s, %v, want the zero value", none.JSON(), err)
	}
}

func TestDeviceAdapters_ChooseTheLowestNumberedFreeDevicesOfTheirOwnKind(t *testing.T) {
	free := definition.NewResources(map[string]int64{"gpu#0": 0, "gpu#1": 1, "gpu#2": 1, "fpga#0": 1})

	got, ok, err := gpuAdapter.Choose(free, detailOfCount(t, 2))

	if err != nil || !ok {
		t.Fatalf("Choose = %v, %v, %v, want ok", got, ok, err)
	}
	if want := definition.NewResources(map[string]int64{"gpu#1": 1, "gpu#2": 1}); got != want {
		t.Errorf("Choose = %v, want %v", got, want)
	}
}

func TestDeviceAdapters_ChooseNothingWhenTooFewDevicesAreFree(t *testing.T) {
	free := definition.NewResources(map[string]int64{"fpga#0": 1})

	if got, ok, err := fpgaAdapter.Choose(free, detailOfCount(t, 2)); err != nil || ok {
		t.Errorf("Choose = %v, %v, %v, want not ok", got, ok, err)
	}
}

func TestDeviceAdapters_RefuseAnAllocationOfTheWrongNumberOfDevices(t *testing.T) {
	err := gpuAdapter.Satisfies(detailOfCount(t, 2), definition.NewResources(map[string]int64{"gpu#0": 1}))
	if err == nil {
		t.Error("Satisfies accepted one device for a request of two")
	}
}

func TestDeviceEvents_CreateANodeWithManyOfBothKindsAndPodsAskingForOneOfEach(t *testing.T) {
	events := deviceEvents()

	var node *corev1.Node
	var pods []*appsv1.ReplicaSet
	for _, e := range events {
		switch o := e.Object().(type) {
		case *corev1.Node:
			node = o
		case *appsv1.ReplicaSet:
			pods = append(pods, o)
		}
	}
	if node == nil || len(pods) == 0 {
		t.Fatalf("events = %v, want a node and Pods", events)
	}
	for _, a := range []adapter.Adapter{gpuAdapter, fpgaAdapter} {
		keys, err := a.NodeKeys(node)
		if err != nil || len(keys.Names()) < 2 {
			t.Errorf("%s NodeKeys of the node = %v, %v, want more than one device", a.Kind(), keys, err)
		}
		for _, rs := range pods {
			detail, err := a.RequestDetail(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: rs.Spec.Template.Annotations}})
			if err != nil || detail != detailOfCount(t, 1) {
				t.Errorf("%s asked for by %s = %s, %v, want 1", a.Kind(), rs.Name, detail.JSON(), err)
			}
		}
	}
}

// Allocation says what is wrong: a request that cannot be read is reported as that, and a
// Pod that asks for devices but holds none is reported as that, without a stray error value.
func TestDeviceAdapters_AllocationNamesTheRealProblemOfAPod(t *testing.T) {
	_, err := gpuAdapter.Allocation(podOfDevices(map[string]string{gpuRequestKey: "many"}))
	if err == nil || !strings.Contains(err.Error(), gpuRequestKey) || strings.Contains(err.Error(), gpuAllocationKey) {
		t.Errorf("Allocation of an unreadable request = %v, want an error about %s only", err, gpuRequestKey)
	}

	_, err = gpuAdapter.Allocation(podOfDevices(map[string]string{gpuRequestKey: "1"}))
	if err == nil || !strings.Contains(err.Error(), gpuAllocationKey) || strings.Contains(err.Error(), "nil") {
		t.Errorf("Allocation of an unplaced Pod = %v, want an error about %s without nil", err, gpuAllocationKey)
	}
}
