package scenario

import (
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/consts"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
)

var testParams = Params{Seed: 42, Inflation: 1.3, Delta: time.Second}

func readTestdata(t *testing.T, elem ...string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(append([]string{"..", "testdata"}, elem...)...))
	if err != nil {
		t.Fatalf("failed to read testdata: %v", err)
	}
	return string(data)
}

func buildSmall(t *testing.T, p Params) []definition.Event {
	t.Helper()
	events, err := Build(
		strings.NewReader(readTestdata(t, "openb_pod_list_small", "openb_node_list_gpu_node.yaml")),
		strings.NewReader(readTestdata(t, "openb_pod_list_small", "openb_pod_list_small.yaml")),
		p,
	)
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}
	return events
}

func nodesOf(events []definition.Event) []*corev1.Node {
	var nodes []*corev1.Node
	for _, e := range events {
		if n, ok := e.Object().(*corev1.Node); ok && e.EventType() == definition.EventTypeCreate {
			nodes = append(nodes, n)
		}
	}
	return nodes
}

func jobsOf(events []definition.Event) []*appsv1.ReplicaSet {
	var jobs []*appsv1.ReplicaSet
	for _, e := range events {
		if j, ok := e.Object().(*appsv1.ReplicaSet); ok {
			jobs = append(jobs, j)
		}
	}
	return jobs
}

func originalLog(t *testing.T) string {
	t.Helper()
	return readTestdata(t, "original", "fgd", "log.txt")
}

func submittedPodNames(t *testing.T, log string) []string {
	t.Helper()
	var names []string
	for _, m := range regexp.MustCompile(`attempt to create pod\([^/]+/([^)]+)\)`).FindAllStringSubmatch(log, -1) {
		names = append(names, m[1])
	}
	if len(names) == 0 {
		t.Fatal("the original simulator's log has no submitted pod")
	}
	return names
}

func TestBuild_SubmitsThePodsInTheOrderTheOriginalSimulatorSubmittedThem(t *testing.T) {
	events := buildSmall(t, testParams)

	var got []string
	for _, j := range jobsOf(events) {
		got = append(got, j.Name)
	}
	want := submittedPodNames(t, originalLog(t))
	if !reflect.DeepEqual(got, want) {
		t.Errorf("submitted pods = %v\nwant (the original simulator's order) %v", got, want)
	}
}

func TestBuild_NamesTheNodesTheWayTheOriginalSimulatorNamedThem(t *testing.T) {
	events := buildSmall(t, testParams)

	var got []string
	for _, n := range nodesOf(events) {
		got = append(got, n.Name)
	}
	want := map[string]bool{}
	for _, m := range regexp.MustCompile(`scheduled to node\(([^)]+)\)`).FindAllStringSubmatch(originalLog(t), -1) {
		want[m[1]] = true
	}
	if len(got) != 5 || len(want) != 5 {
		t.Fatalf("nodes = %v, the original simulator's nodes = %v, want 5 of each", got, want)
	}
	for _, name := range got {
		if !want[name] {
			t.Errorf("node %q is not one the original simulator named: %v", name, want)
		}
	}
}

func TestBuild_NamesTheNodesOfALongerListTheWayTheOriginalSimulatorNamedThem(t *testing.T) {
	events, err := Build(
		strings.NewReader(readTestdata(t, "openb_pod_list_small", "openb_node_list_14_nodes.yaml")),
		strings.NewReader(readTestdata(t, "openb_pod_list_small", "openb_pod_list_small.yaml")),
		testParams,
	)
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}

	got := map[string]bool{}
	for _, n := range nodesOf(events) {
		got[n.Name] = true
	}
	want := map[string]bool{}
	for _, m := range regexp.MustCompile(`scheduled to node\(([^)]+)\)`).FindAllStringSubmatch(readTestdata(t, "original", "fgd-14-nodes", "log.txt"), -1) {
		want[m[1]] = true
	}
	if len(want) != 14 || !reflect.DeepEqual(got, want) {
		t.Errorf("node names = %v\nwant (the original simulator's) %v", got, want)
	}
}

func TestBuild_ThePodsAddedToReachTheInflationAreTheOnesTheOriginalSimulatorAdded(t *testing.T) {
	jobs := jobsOf(buildSmall(t, testParams))

	if len(jobs) == 0 {
		t.Fatal("no pod was submitted")
	}
	for _, j := range jobs {
		if added := strings.Contains(j.Name, "-tuned-"); alibaba.IsAdded(j) != added {
			t.Errorf("pod %s: marked as added = %v, want %v", j.Name, alibaba.IsAdded(j), added)
		}
	}
}

func TestBuild_GivesNoPodAnExecutionDuration(t *testing.T) {
	jobs := jobsOf(buildSmall(t, testParams))

	if len(jobs) == 0 {
		t.Fatal("no pod was submitted")
	}
	for _, j := range jobs {
		if _, ok := j.Spec.Template.Annotations[definition.ExecutionDurationAnnotationKey(consts.UserID)]; ok {
			t.Errorf("pod %s has an execution duration", j.Name)
		}
	}
}

func TestBuild_RefusesAnInputWhoseTraceAlreadyAsksForMoreGPUThanTheInflationAllows(t *testing.T) {
	_, err := Build(
		strings.NewReader(readTestdata(t, "openb_pod_list_small", "openb_node_list_gpu_node.yaml")),
		strings.NewReader(readTestdata(t, "openb_pod_list_small", "openb_pod_list_small.yaml")),
		Params{Seed: 42, Inflation: 0.5, Delta: time.Second},
	)

	if err == nil {
		t.Error("Build returned no error, want one: the original simulator would remove pods here, which this experiment does not rebuild")
	}
}

func TestBuild_RefusesAnInputWhereNoPodAsksForAGPUInsteadOfAddingPodsForever(t *testing.T) {
	cpuOnlyPod := "apiVersion: v1\nkind: Pod\nmetadata:\n  name: cpu-only\nspec:\n  containers:\n  - name: main\n    resources:\n      requests:\n        cpu: 1000m\n        memory: 1024Mi\n"
	type result struct{ err error }
	done := make(chan result, 1)

	go func() {
		_, err := Build(
			strings.NewReader(readTestdata(t, "openb_pod_list_small", "openb_node_list_gpu_node.yaml")),
			strings.NewReader(cpuOnlyPod), testParams,
		)
		done <- result{err}
	}()

	select {
	case r := <-done:
		if r.err == nil {
			t.Error("Build returned no error, want one")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Build did not return: it keeps adding pods that never ask for a GPU")
	}
}

func TestBuild_SubmitsEachPodDeltaAfterThePreviousOneAndTheFirstWithTheNodes(t *testing.T) {
	events := buildSmall(t, Params{Seed: 42, Inflation: 1.3, Delta: 7 * time.Second})
	if len(nodesOf(events)) == 0 || len(jobsOf(events)) == 0 {
		t.Fatalf("Build gave %d node events and %d pod events, want both to be at least 1", len(nodesOf(events)), len(jobsOf(events)))
	}

	var intervals []time.Duration
	for _, e := range events {
		intervals = append(intervals, e.Interval())
	}
	nodeCount := len(nodesOf(events))
	for i, interval := range intervals {
		want := 7 * time.Second
		if i <= nodeCount {
			want = 0
		}
		if interval != want {
			t.Errorf("event %d: interval = %v, want %v", i, interval, want)
		}
	}
}

func TestBuild_GivesEachNodeTheNumberOfPodsItsFileGives(t *testing.T) {
	events := buildSmall(t, testParams)
	if len(nodesOf(events)) == 0 {
		t.Fatal("Build gave no node events, want at least 1")
	}

	for _, n := range nodesOf(events) {
		if got := n.Status.Capacity.Pods().Value(); got != 1001 {
			t.Errorf("node %s: pod capacity = %d, want 1001 (the file's)", n.Name, got)
		}
		if got := n.Status.Allocatable.Pods().Value(); got != 1001 {
			t.Errorf("node %s: allocatable pods = %d, want 1001 (the file's)", n.Name, got)
		}
	}
}

func TestBuild_AddsNoPodWhenThePodsAlreadyAskForExactlyTheGPUTheInflationAllows(t *testing.T) {
	node := "apiVersion: v1\nkind: Node\nmetadata:\n  name: n0\nstatus:\n  capacity:\n    alibabacloud.com/gpu-count: '1'\n    cpu: 8000m\n    memory: 8192Mi\n    pods: '110'\n"
	pods := "apiVersion: v1\nkind: Pod\nmetadata:\n  name: gpu\n  annotations:\n    alibabacloud.com/gpu-count: '1'\n    alibabacloud.com/gpu-milli: '1000'\nspec:\n  containers:\n  - name: main\n    resources:\n      requests:\n        cpu: 1000m\n        memory: 1024Mi\n---\n" +
		"apiVersion: v1\nkind: Pod\nmetadata:\n  name: cpu\nspec:\n  containers:\n  - name: main\n    resources:\n      requests:\n        cpu: 1000m\n        memory: 1024Mi\n"

	for seed := int64(1); seed <= 20; seed++ {
		events, err := Build(strings.NewReader(node), strings.NewReader(pods), Params{Seed: seed, Inflation: 1, Delta: time.Second})
		if err != nil {
			t.Fatalf("seed %d: Build failed: %v", seed, err)
		}
		if got := len(jobsOf(events)); got != 2 {
			t.Errorf("seed %d: submitted pods = %d, want 2 (none added)", seed, got)
		}
	}
}
