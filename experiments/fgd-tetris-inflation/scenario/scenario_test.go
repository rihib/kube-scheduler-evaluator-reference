package scenario

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/consts"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
)

const nodesCSVHeader = "sn,cpu_milli,memory_mib,gpu,model\n"
const podsCSVHeader = "name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time\n"

func build(t *testing.T, nodes, pods string, p Params) ([]definition.Event, error) {
	t.Helper()
	return Build(strings.NewReader(nodesCSVHeader+nodes), strings.NewReader(podsCSVHeader+pods), p)
}

func mustBuild(t *testing.T, nodes, pods string, p Params) []definition.Event {
	t.Helper()
	events, err := build(t, nodes, pods, p)
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	return events
}

func defaultParams() Params {
	return Params{Seed: 42, Inflation: 1.0, Interval: 100 * time.Microsecond, DurationScale: 1}
}

func nodeCreates(events []definition.Event) []*corev1.Node {
	var nodes []*corev1.Node
	for _, e := range events {
		if node, ok := e.Object().(*corev1.Node); ok && e.EventType() == definition.EventTypeCreate {
			nodes = append(nodes, node)
		}
	}
	return nodes
}

func podCreates(events []definition.Event) []definition.Event {
	var pods []definition.Event
	for _, e := range events {
		if _, ok := e.Object().(*appsv1.ReplicaSet); ok && e.EventType() == definition.EventTypeCreate {
			pods = append(pods, e)
		}
	}
	return pods
}

func podNames(events []definition.Event) []string {
	var names []string
	for _, e := range podCreates(events) {
		names = append(names, e.Object().(*appsv1.ReplicaSet).Name)
	}
	return names
}

func inputName(node *corev1.Node) string {
	_, name, _ := strings.Cut(node.Name, "-")
	return name
}

func TestBuild_UsesEveryGPUNodeAndNoOther(t *testing.T) {
	events := mustBuild(t,
		"openb-node-cpu,64000,524288,0,\n"+
			"openb-node-a,8000,65536,2,V100M16\n"+
			"openb-node-b,8000,65536,2,V100M16\n"+
			"openb-node-c,8000,65536,8,V100M32\n",
		"openb-pod-0,1000,1024,1,1000,,LS,Running,0,1000,0\n",
		defaultParams())

	var names []string
	for _, n := range nodeCreates(events) {
		names = append(names, inputName(n))
	}
	want := []string{"openb-node-a", "openb-node-b", "openb-node-c"}
	if strings.Join(names, ",") != strings.Join(want, ",") {
		t.Errorf("created nodes = %v, want %v", names, want)
	}
}

func TestBuild_AddsCopiesUntilTheNextOneWouldExceedTheInflatedCapacity(t *testing.T) {
	params := defaultParams()
	params.Inflation = 1.5
	events := mustBuild(t,
		"openb-node-a,8000,65536,2,V100M16\n",
		"openb-pod-0,1000,1024,1,1000,,LS,Running,0,1000,0\n",
		params)

	names := podNames(events)
	if len(names) != 3 {
		t.Fatalf("pod count = %d (%v), want 3: the original and two copies, since a third copy would make 4000 > 2000*1.5", len(names), names)
	}
	seen := map[string]bool{}
	for _, name := range names {
		if seen[name] {
			t.Errorf("pod name %q appears twice in %v, want unique names", name, names)
		}
		seen[name] = true
	}
	if !seen["openb-pod-0"] {
		t.Errorf("pod names = %v, want the original openb-pod-0 among them", names)
	}
}

func TestBuild_LeavesPendingPodsOutAndNeverCopiesThem(t *testing.T) {
	params := defaultParams()
	params.Inflation = 1.5
	events := mustBuild(t,
		"openb-node-a,8000,65536,2,V100M16\n",
		"openb-pod-pending,1000,1024,1,1000,,LS,Pending,0,0,\n"+
			"openb-pod-running,1000,1024,1,1000,,LS,Running,10,1010,10\n",
		params)

	names := podNames(events)
	if len(names) != 3 {
		t.Fatalf("pod names = %v, want 3 pods of the running pod only", names)
	}
	for _, name := range names {
		if !strings.HasPrefix(name, "openb-pod-running") {
			t.Errorf("pod name %q, want only the running pod and its copies", name)
		}
	}
}

func TestBuild_ShufflesPodsInsteadOfOrderingThemByCreationTime(t *testing.T) {
	var pods strings.Builder
	var creationOrder []string
	for i := 0; i < 12; i++ {
		name := fmt.Sprintf("openb-pod-%02d", i)
		creationOrder = append(creationOrder, name)
		fmt.Fprintf(&pods, "%s,1000,1024,1,1000,,LS,Running,%d,%d,%d\n", name, i*10, i*10+500, i*10)
	}
	events := mustBuild(t, "openb-node-a,64000,524288,12,V100M16\n", pods.String(), defaultParams())

	names := podNames(events)
	if len(names) != 12 {
		t.Fatalf("pod count = %d, want the 12 originals and no copies", len(names))
	}
	if slices.Equal(names, creationOrder) {
		t.Errorf("pod order = %v, want a shuffled order, not the creation_time order", names)
	}
}

func TestBuild_SubmitsTheFirstPodAtOnceAndEveryOtherPodOneIntervalAfterThePrevious(t *testing.T) {
	params := defaultParams()
	params.Inflation = 3.0
	params.Interval = 250 * time.Microsecond
	events := mustBuild(t,
		"openb-node-a,8000,65536,1,V100M16\n",
		"openb-pod-0,1000,1024,1,1000,,LS,Running,0,1000,0\n",
		params)

	var intervals []time.Duration
	for _, e := range podCreates(events) {
		intervals = append(intervals, e.Interval())
	}
	want := []time.Duration{0, 250 * time.Microsecond, 250 * time.Microsecond}
	if !slices.Equal(intervals, want) {
		t.Errorf("pod intervals = %v, want %v", intervals, want)
	}
}

func TestBuild_DeletesEveryNodeAfterTheLastPodWithTheFirstDeletionWaitingLongest(t *testing.T) {
	events := mustBuild(t,
		"openb-node-a,8000,65536,2,V100M16\n"+
			"openb-node-b,8000,65536,2,V100M16\n",
		"openb-pod-0,1000,1024,1,1000,,LS,Running,0,1000,0\n",
		defaultParams())

	tail := events[len(events)-2:]
	var got []string
	for _, e := range tail {
		node, ok := e.Object().(*corev1.Node)
		if !ok || e.EventType() != definition.EventTypeDelete {
			t.Fatalf("last events = %v, want the deletions of the two nodes", tail)
		}
		got = append(got, fmt.Sprintf("%s %v", inputName(node), e.Interval()))
	}
	want := []string{
		fmt.Sprintf("openb-node-a %v", clusterdata.NodeDeletionDelay),
		"openb-node-b 0s",
	}
	if !slices.Equal(got, want) {
		t.Errorf("node deletions = %v, want %v", got, want)
	}
}

func TestBuild_ScalesEveryPodsExecutionDurationByDurationScale(t *testing.T) {
	cases := []struct {
		name  string
		scale float64
		want  string
	}{
		{"1 より大きい倍率は実行時間を延ばす", 2, "33m20s"},
		{"1 より小さい倍率は実行時間を縮める", 0.5, "8m20s"},
		{"倍率 1 は実行時間を変えない", 1, "16m40s"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			params := defaultParams()
			params.DurationScale = tc.scale
			events := mustBuild(t,
				"openb-node-a,8000,65536,1,V100M16\n",
				"openb-pod-0,1000,1024,1,1000,,LS,Running,0,1500,500\n",
				params)

			pods := podCreates(events)
			if len(pods) != 1 {
				t.Fatalf("pod count = %d, want 1", len(pods))
			}
			job := pods[0].Object().(*appsv1.ReplicaSet)
			got := job.Spec.Template.Annotations[definition.ExecutionDurationAnnotationKey(consts.UserID)]
			if got != tc.want {
				t.Errorf("execution duration = %q, want %q (trace duration 1000s x %v)", got, tc.want, tc.scale)
			}
		})
	}
}

func TestBuild_RefusesWhenTheLastPodIsSubmittedNoEarlierThanTheShortestExecutionDuration(t *testing.T) {
	cases := []struct {
		name     string
		interval time.Duration
		scale    float64
		wantAll  []string
	}{
		{
			name:     "最後の投入の時刻が一番短い実行時間とちょうど同じ",
			interval: 5 * time.Second,
			scale:    1,
			wantAll:  []string{"3 pods", "shortest execution duration 10s", "last pod is submitted at 10s", "--interval below 5s", "--duration-scale above 1"},
		},
		{
			name:     "倍率で実行時間を縮めたぶん、最後の投入のほうが遅い",
			interval: 5 * time.Second,
			scale:    0.5,
			wantAll:  []string{"3 pods", "shortest execution duration 5s", "last pod is submitted at 10s", "--interval below 2.5s", "--duration-scale above 1"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			params := defaultParams()
			params.Inflation = 3.0
			params.Interval = tc.interval
			params.DurationScale = tc.scale

			_, err := build(t,
				"openb-node-a,8000,65536,1,V100M16\n",
				"openb-pod-0,1000,1024,1,1000,,LS,Running,0,1010,1000\n",
				params)

			if !errors.Is(err, ErrSubmissionNotBeforeShortestPodFinishes) {
				t.Fatalf("Build() error = %v, want ErrSubmissionNotBeforeShortestPodFinishes", err)
			}
			for _, want := range tc.wantAll {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err.Error(), want)
				}
			}
		})
	}
}

func TestBuild_AcceptsALastSubmissionJustBeforeTheShortestExecutionDuration(t *testing.T) {
	params := defaultParams()
	params.Inflation = 3.0
	params.Interval = 4 * time.Second

	_, err := build(t,
		"openb-node-a,8000,65536,1,V100M16\n",
		"openb-pod-0,1000,1024,1,1000,,LS,Running,0,1010,1000\n",
		params)

	if err != nil {
		t.Errorf("Build() error = %v, want none (last submission 8s < shortest duration 10s)", err)
	}
}

func TestBuild_RefusesWhenNoPodAsksForAGPUBecauseNothingCouldInflateTheRequests(t *testing.T) {
	cases := map[string]string{
		"Pod が 1 つも無い":        "",
		"Pending の Pod しか無い":  "openb-pod-pending,1000,1024,1,1000,,LS,Pending,0,0,\n",
		"どの Pod も GPU を要求しない": "openb-pod-cpu,1000,1024,0,0,,LS,Running,0,1000,0\n",
	}
	for name, pods := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := build(t, "openb-node-a,8000,65536,2,V100M16\n", pods, defaultParams())

			if err == nil || !strings.Contains(err.Error(), "GPU") {
				t.Errorf("Build() error = %v, want an error that says no pod asks for a GPU", err)
			}
		})
	}
}

func TestBuild_CountsAPodsGPURequestAsGPUMilliTimesNumGPU(t *testing.T) {
	params := defaultParams()
	params.Inflation = 1.5
	events := mustBuild(t,
		"openb-node-a,64000,524288,4,V100M16\n",
		"openb-pod-0,1000,1024,2,500,,LS,Running,0,1000,0\n",
		params)

	names := podNames(events)
	if len(names) != 6 {
		t.Errorf("pod count = %d (%v), want 6: each pod asks for 2 x 500 = 1000 milli, and 4 GPUs x 1000 x 1.5 = 6000", len(names), names)
	}
}

func TestBuild_TakesTheShortestExecutionDurationFromAllPods(t *testing.T) {
	var pods strings.Builder
	for i := 0; i < 12; i++ {
		duration := 1000
		if i == 2 {
			duration = 10
		}
		fmt.Fprintf(&pods, "openb-pod-%02d,1000,1024,1,1000,,LS,Running,%d,%d,%d\n", i, i*10, i*10+duration, i*10)
	}
	params := defaultParams()
	params.Interval = 2 * time.Second

	_, err := build(t, "openb-node-a,64000,524288,12,V100M16\n", pods.String(), params)

	if !errors.Is(err, ErrSubmissionNotBeforeShortestPodFinishes) {
		t.Errorf("Build() error = %v, want ErrSubmissionNotBeforeShortestPodFinishes: the last pod is submitted at 22s, after the 10s pod finishes", err)
	}
}

func TestBuild_SameSeedGivesSameOrderAndAnotherSeedGivesAnother(t *testing.T) {
	var pods strings.Builder
	for i := 0; i < 12; i++ {
		fmt.Fprintf(&pods, "openb-pod-%02d,1000,1024,1,1000,,LS,Running,%d,%d,%d\n", i, i*10, i*10+500, i*10)
	}
	orderFor := func(seed int64) []string {
		params := defaultParams()
		params.Seed = seed
		return podNames(mustBuild(t, "openb-node-a,64000,524288,12,V100M16\n", pods.String(), params))
	}

	first, again, other := orderFor(1), orderFor(1), orderFor(2)

	if !slices.Equal(first, again) {
		t.Errorf("seed 1 gave %v and then %v, want the same order", first, again)
	}
	if slices.Equal(first, other) {
		t.Errorf("seeds 1 and 2 both gave %v, want different orders", first)
	}
}

func TestBuild_NumbersTheNodeNamesInAnOrderTheSeedDecides(t *testing.T) {
	const nodeCount = 12
	var nodes strings.Builder
	for i := 0; i < nodeCount; i++ {
		fmt.Fprintf(&nodes, "openb-node-%02d,8000,65536,2,V100M16\n", i)
	}
	namesFor := func(seed int64) []string {
		params := defaultParams()
		params.Seed = seed
		var names []string
		for _, n := range nodeCreates(mustBuild(t, nodes.String(), "openb-pod-0,1000,1024,1,1000,,LS,Running,0,1000,0\n", params)) {
			names = append(names, n.Name)
		}
		return names
	}

	first, again, other := namesFor(1), namesFor(1), namesFor(2)

	var numbers []string
	for _, name := range first {
		number, _, _ := strings.Cut(name, "-")
		numbers = append(numbers, number)
	}
	slices.Sort(numbers)
	want := []string{"0000", "0001", "0002", "0003", "0004", "0005", "0006", "0007", "0008", "0009", "0010", "0011"}
	if !slices.Equal(numbers, want) {
		t.Errorf("numbers in front of the node names = %v, want each of %v once", numbers, want)
	}
	if !slices.Equal(first, again) {
		t.Errorf("seed 1 gave %v and then %v, want the same names", first, again)
	}
	if slices.Equal(first, other) {
		t.Errorf("seeds 1 and 2 both gave %v, want different names", first)
	}
}

func TestBuild_MarksTheCopiesAsAddedAndLeavesTheInputPodsUnmarked(t *testing.T) {
	params := defaultParams()
	params.Inflation = 1.5
	events := mustBuild(t,
		"openb-node-a,8000,65536,2,V100M16\n",
		"openb-pod-0,1000,1024,1,1000,,LS,Running,0,1000,0\n",
		params)

	added := map[string]bool{}
	for _, e := range podCreates(events) {
		rs := e.Object().(*appsv1.ReplicaSet)
		added[rs.Name] = alibaba.IsAdded(rs)
	}

	if len(added) != 3 || added["openb-pod-0"] || !added["openb-pod-0-copy-1"] || !added["openb-pod-0-copy-2"] {
		t.Errorf("added = %v, want only the 2 copies marked", added)
	}
}
