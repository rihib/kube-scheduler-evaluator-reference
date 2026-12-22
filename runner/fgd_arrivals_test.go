package runner

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/consts"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/tiebreak"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func gpuNode(name string, cpuMilli int64) definition.Event {
	list := corev1.ResourceList{
		corev1.ResourceCPU:    *resource.NewMilliQuantity(cpuMilli, resource.DecimalSI),
		corev1.ResourceMemory: resource.MustParse("8Gi"),
		corev1.ResourcePods:   resource.MustParse("110"),
	}
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: map[string]string{alibaba.CountKey: "1"}},
		Status:     corev1.NodeStatus{Capacity: list, Allocatable: list},
	}
	node.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Node"))
	return definition.NewEvent(definition.EventTypeCreate, node, time.Second)
}

func gpuJob(name string, cpuMilli, gpuMilli int64) definition.Event {
	labels := map[string]string{"app": name}
	cpu := *resource.NewMilliQuantity(cpuMilli, resource.DecimalSI)
	job := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: appsv1.ReplicaSetSpec{
			Replicas: ptr.To[int32](1),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: labels,
					Annotations: map[string]string{
						definition.ExecutionDurationAnnotationKey(consts.UserID): time.Hour.String(),
						alibaba.MilliKey: strconv.FormatInt(gpuMilli, 10),
					},
				},
				Spec: corev1.PodSpec{
					SchedulerName: podSchedulerName,
					Containers: []corev1.Container{{
						Name:      "c",
						Image:     "registry.example.com/c:1.0",
						Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: cpu}, Limits: corev1.ResourceList{corev1.ResourceCPU: cpu}},
					}},
				},
			},
		},
	}
	job.SetGroupVersionKind(appsv1.SchemeGroupVersion.WithKind("ReplicaSet"))
	return definition.NewEvent(definition.EventTypeCreate, job, time.Second)
}

func nodeOfTheOnlyPod(t *testing.T, podCPUMilli int64, params func(*Params)) string {
	t.Helper()
	return firstAssignedNode(t, []definition.Event{
		gpuNode("node-0", 3500), gpuNode("node-1", 100000), gpuJob("job-0", podCPUMilli, 500),
	}, params)
}

func firstAssignedNode(t *testing.T, events []definition.Event, params func(*Params)) string {
	t.Helper()
	store := &fakeRecordStore{}
	var stderr bytes.Buffer
	p := baseParams(store, &stderr, "fgd")
	p.Scenario = Scenario{Name: "test-input", Events: events}
	p.Adapters = []adapter.Adapter{alibaba.Adapter{}}
	params(&p)
	if code := Run(context.Background(), p); code != 0 || len(store.runs) != 1 {
		t.Fatalf("exit code = %d, runs = %d, want 0 and 1 (stderr: %s)", code, len(store.runs), stderr.String())
	}
	for _, tr := range store.runs[0].transitions {
		if tr["operation"] == "assign_node" && tr["state"] == "assigned_node" {
			return tr["after"].(string)
		}
	}
	t.Fatalf("the pod was not assigned to a node")
	return ""
}

func fixedArrivals(requests ...fragmentation.Request) Arrivals {
	return func([]definition.Event) ([]fragmentation.Request, error) { return requests, nil }
}

const rankPrefersNode0Seed = 1

func TestRun_FGDWithArrivalsBuildsTheDistributionFromTheRequestsTheExperimentGives(t *testing.T) {
	options := fgd.Options{TieBreak: tiebreak.BySeed(rankPrefersNode0Seed)}
	cases := []struct {
		name     string
		arrivals Arrivals
		want     string
	}{
		{
			"a class needing more CPU than node 0 keeps after the pod, so node 0 scores lower",
			fixedArrivals(fragmentation.Request{MilliCPU: 3000, MilliGPU: 500, GPUCount: 1}),
			"node-1",
		},
		{
			"a class every node keeps CPU for, so the scores tie and the rank decides",
			fixedArrivals(fragmentation.Request{MilliCPU: 100, MilliGPU: 500, GPUCount: 1}),
			"node-0",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := nodeOfTheOnlyPod(t, 1000, func(p *Params) {
				p.ConfiguredSchedulers = Registry{"fgd": FGDWithArrivals(options, tc.arrivals)}
			})
			if got != tc.want {
				t.Errorf("the pod was placed on %s, want %s", got, tc.want)
			}
		})
	}
}

const sameTieRuns = 16

func TestRun_TheCommonFGDBuildsItsDistributionFromEveryPodOfTheInput(t *testing.T) {
	for run := 1; run <= sameTieRuns; run++ {
		got := nodeOfTheOnlyPod(t, 3000, func(*Params) {})

		if want := "node-1"; got != want {
			t.Fatalf("run %d of %d placed the pod on %s, want %s every time (the input's only class needs more CPU than node 0 keeps after the pod; a distribution that leaves it out ties the nodes and picks one at random)", run, sameTieRuns, got, want)
		}
	}
}

func addedJob(name string, cpuMilli, gpuMilli int64) definition.Event {
	e := gpuJob(name, cpuMilli, gpuMilli)
	alibaba.MarkAdded(e.Object().(*appsv1.ReplicaSet))
	return e
}

func TestRun_FGDWithArrivalsOfTheBasePodsIgnoresAPodAddedToTheTraceWhenBuildingTheDistribution(t *testing.T) {
	options := fgd.Options{TieBreak: tiebreak.BySeed(rankPrefersNode0Seed)}
	events := func() []definition.Event {
		return []definition.Event{
			gpuNode("node-0", 3500), gpuNode("node-1", 100000),
			gpuJob("job-0", 1000, 500), gpuJob("job-1", 3000, 500), addedJob("job-2", 100000, 500),
		}
	}
	cases := []struct {
		name     string
		arrivals Arrivals
		want     string
	}{
		{"the base pods only: the 3000-milli class makes node 0 score lower", fgd.BaseRequestsFromEvents, "node-1"},
		{"every pod: the added 100000-milli class makes node 1 score as low, so node 0 wins", fgd.RequestsFromEvents, "node-0"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := firstAssignedNode(t, events(), func(p *Params) {
				p.ConfiguredSchedulers = Registry{"fgd": FGDWithArrivals(options, tc.arrivals)}
			})
			if got != tc.want {
				t.Errorf("the first pod was placed on %s, want %s", got, tc.want)
			}
		})
	}
}

func TestRun_FailsWithoutRunningWhenTheArrivalsCannotBeRead(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer
	p := baseParams(store, &stderr, "fgd")
	p.ConfiguredSchedulers = Registry{"fgd": FGDWithArrivals(fgd.Options{}, func([]definition.Event) ([]fragmentation.Request, error) {
		return nil, errors.New("arrivals: cannot read the pods")
	})}

	code := Run(context.Background(), p)

	if code == 0 || len(store.runs) != 0 {
		t.Errorf("exit code = %d, runs = %d, want non-zero and no run", code, len(store.runs))
	}
	if !strings.Contains(stderr.String(), "cannot read the pods") {
		t.Errorf("stderr = %q, want it to carry the arrivals' error", stderr.String())
	}
}
