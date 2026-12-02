package main

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
)

const gpu2023NodesCSV = "sn,cpu_milli,memory_mib,gpu,model\n" +
	"openb-node-0000,32000,262144,8,V100M16\n"

const gpu2023PodsHeader = "name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time\n"

func jobsOf(t *testing.T, events []definition.Event) []*appsv1.ReplicaSet {
	t.Helper()
	var jobs []*appsv1.ReplicaSet
	for _, e := range events {
		if job, ok := e.Object().(*appsv1.ReplicaSet); ok {
			jobs = append(jobs, job)
		}
	}
	return jobs
}

// GPU を求める Pod は nvidia.com/gpu を整数で要求し、GPU を求めない Pod は
// nvidia.com/gpu を 0 でも要求しない。
func TestGPU2023Events_RequestsNvidiaGPUOnlyForPodsThatWantGPUs(t *testing.T) {
	pods := gpu2023PodsHeader +
		"openb-pod-gpu,1000,1024,2,1000,,LS,Running,0,100,0\n" +
		"openb-pod-cpu,1000,1024,0,0,,LS,Running,10,110,10\n"

	events, err := gpu2023Events(strings.NewReader(gpu2023NodesCSV), strings.NewReader(pods))

	if err != nil {
		t.Fatalf("gpu2023Events failed: %v", err)
	}
	jobs := jobsOf(t, events)
	if len(jobs) != 2 {
		t.Fatalf("job count = %d, want 2", len(jobs))
	}
	gpu := jobs[0].Spec.Template.Spec.Containers[0].Resources.Requests[corev1.ResourceName("nvidia.com/gpu")]
	if gpu.String() != "2" {
		t.Errorf("GPU pod's nvidia.com/gpu request = %q, want \"2\"", gpu.String())
	}
	if _, ok := jobs[1].Spec.Template.Spec.Containers[0].Resources.Requests[corev1.ResourceName("nvidia.com/gpu")]; ok {
		t.Errorf("CPU-only pod requests nvidia.com/gpu, want no such request")
	}
}

// ノードは Pod がすべて終わったあとに消える（最初の削除だけが長い間隔を持つ）。
func TestGPU2023Events_DeletesNodesAfterEveryPod(t *testing.T) {
	pods := gpu2023PodsHeader + "openb-pod-cpu,1000,1024,0,0,,LS,Running,0,100,0\n"

	events, err := gpu2023Events(strings.NewReader(gpu2023NodesCSV), strings.NewReader(pods))

	if err != nil {
		t.Fatalf("gpu2023Events failed: %v", err)
	}
	last := events[len(events)-1]
	if last.EventType() != definition.EventTypeDelete || last.Interval() != clusterdata.NodeDeletionDelay {
		t.Errorf("last event = %v after %v, want a node deletion after %v", last.EventType(), last.Interval(), clusterdata.NodeDeletionDelay)
	}
	if _, ok := last.Object().(*corev1.Node); !ok {
		t.Errorf("last event's object is %T, want *corev1.Node", last.Object())
	}
}

// 不正な行は、panic ではなくエラーで返る。
func TestGPU2023Events_ReturnsAnErrorForAMalformedPodList(t *testing.T) {
	for name, pods := range map[string]string{
		"too few columns":             gpu2023PodsHeader + "openb-pod-0,1000,1024\n",
		"empty pod name":              gpu2023PodsHeader + ",1000,1024,0,0,,LS,Running,0,100,0\n",
		"negative execution time":     gpu2023PodsHeader + "openb-pod-0,1000,1024,0,0,,LS,Running,100,0,0\n",
		"creation times going back":   gpu2023PodsHeader + "openb-pod-0,1000,1024,0,0,,LS,Running,100,200,0\nopenb-pod-1,1000,1024,0,0,,LS,Running,10,200,0\n",
		"number that is not a number": gpu2023PodsHeader + "openb-pod-0,many,1024,0,0,,LS,Running,0,100,0\n",
	} {
		t.Run(name, func(t *testing.T) {
			events, err := gpu2023Events(strings.NewReader(gpu2023NodesCSV), strings.NewReader(pods))

			if err == nil {
				t.Errorf("gpu2023Events returned %d events and no error, want an error", len(events))
			}
		})
	}
}

func podIntervals(t *testing.T, events []definition.Event) []time.Duration {
	t.Helper()
	var intervals []time.Duration
	for _, e := range events {
		if _, ok := e.Object().(*appsv1.ReplicaSet); ok {
			intervals = append(intervals, e.Interval())
		}
	}
	return intervals
}

// 最初の Pod は待たず、以降の Pod は前の Pod との作成の時刻の差だけ待つ。
func TestGPU2023Events_SubmitsPodsAtTheirTraceCreationTimes(t *testing.T) {
	pods := gpu2023PodsHeader +
		"openb-pod-0,1000,1024,0,0,,LS,Running,0,100,0\n" +
		"openb-pod-1,1000,1024,0,0,,LS,Running,10,110,10\n" +
		"openb-pod-2,1000,1024,0,0,,LS,Running,30,130,30\n"

	events, err := gpu2023Events(strings.NewReader(gpu2023NodesCSV), strings.NewReader(pods))

	if err != nil {
		t.Fatalf("gpu2023Events failed: %v", err)
	}
	got := podIntervals(t, events)
	want := []time.Duration{0, 10 * time.Second, 20 * time.Second}
	if !slices.Equal(got, want) {
		t.Errorf("pod intervals = %v, want %v", got, want)
	}
}

// 前の Pod と作成の時刻が同じ Pod は、待たずに投入する。
func TestGPU2023Events_SubmitsPodsCreatedAtTheSameTimeWithoutWaiting(t *testing.T) {
	pods := gpu2023PodsHeader +
		"openb-pod-0,1000,1024,0,0,,LS,Running,5,100,5\n" +
		"openb-pod-1,1000,1024,0,0,,LS,Running,5,110,5\n" +
		"openb-pod-2,1000,1024,0,0,,LS,Running,12,130,12\n"

	events, err := gpu2023Events(strings.NewReader(gpu2023NodesCSV), strings.NewReader(pods))

	if err != nil {
		t.Fatalf("gpu2023Events failed: %v", err)
	}
	got := podIntervals(t, events)
	want := []time.Duration{0, 0, 7 * time.Second}
	if !slices.Equal(got, want) {
		t.Errorf("pod intervals = %v, want %v", got, want)
	}
}

func TestGPU2023Events_NamesTheOutOfOrderPodsInTheError(t *testing.T) {
	pods := gpu2023PodsHeader +
		"openb-pod-first,1000,1024,0,0,,LS,Running,100,200,0\n" +
		"openb-pod-second,1000,1024,0,0,,LS,Running,10,200,0\n"

	_, err := gpu2023Events(strings.NewReader(gpu2023NodesCSV), strings.NewReader(pods))

	if err == nil {
		t.Fatalf("gpu2023Events returned no error, want one")
	}
	for _, name := range []string{"openb-pod-first", "openb-pod-second"} {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("error = %q, want it to name %s", err.Error(), name)
		}
	}
}
