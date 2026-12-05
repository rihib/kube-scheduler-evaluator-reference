package tetris

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
)

func podKey(name string) definition.PodKey {
	return definition.PodKey{Namespace: "default", Name: name}
}

func bindOf(t *testing.T, d definition.Decision) definition.Bind {
	t.Helper()
	b, ok := d.(definition.Bind)
	if !ok {
		t.Fatalf("decision = %#v, want a definition.Bind", d)
	}
	return b
}

type podRequest struct {
	milliCPU    int64
	memoryBytes int64
	gpuMilli    int64
	gpuCount    int
}

func (r podRequest) resources() definition.Resources {
	return definition.NewResources(map[string]int64{"cpu": r.milliCPU, "memory": r.memoryBytes})
}

func (r podRequest) details() map[string]definition.RequestDetail {
	if r.gpuCount == 0 {
		return nil
	}
	shares := make([]string, r.gpuCount)
	for i := range shares {
		shares[i] = strconv.FormatInt(r.gpuMilli, 10)
	}
	d, err := definition.NewRequestDetail(map[string]any{"shares": shares})
	if err != nil {
		panic(err)
	}
	return map[string]definition.RequestDetail{"gpu": d}
}

func pendingOf(name string, r podRequest) definition.PendingPod {
	return definition.PendingPod{Key: podKey(name), Request: r.resources(), Details: r.details()}
}

func completedOf(r podRequest, duration time.Duration) definition.CompletedPod {
	start := time.Unix(0, 0)
	return definition.CompletedPod{Request: r.resources(), Details: r.details(), StartedAt: start, FinishedAt: start.Add(duration)}
}

func nodeOf(name string, milliCPU, memoryBytes int64, gpuFree ...int64) definition.Node {
	capacity := map[string]int64{"cpu": milliCPU, "memory": memoryBytes}
	free := map[string]int64{"cpu": milliCPU, "memory": memoryBytes}
	keyKinds := map[string]string{}
	for i, f := range gpuFree {
		key := adapter.Key("gpu", i)
		capacity[key] = 1000
		free[key] = f
		keyKinds[key] = "gpu"
	}
	node := definition.NewNode(name, definition.NewResources(capacity), 10, keyKinds)
	node.Free = definition.NewResources(free)
	return node
}

func scheduleWith(s definition.ClusterState, adapters ...adapter.Adapter) ([]definition.Decision, error) {
	scheduler, err := New(adapters...)()
	if err != nil {
		return nil, err
	}
	if s.Adapters == nil {
		s.Adapters = adapter.ForEvaluator(adapters)
	}
	return scheduler.Schedule(context.Background(), s)
}

func schedule(t *testing.T, s definition.ClusterState) []definition.Decision {
	t.Helper()
	decisions, err := scheduleWith(s, alibaba.Adapter{})
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	return decisions
}

func TestSchedule_PicksHigherAlignmentMinusEpsilonTimesWorkOverHigherAlignmentAlone(t *testing.T) {
	reqHighAlignment := podRequest{milliCPU: 600}
	reqLowAlignment := podRequest{milliCPU: 500}
	s := definition.ClusterState{
		Nodes:   []definition.Node{nodeOf("n", 1000, 0)},
		Pending: []definition.PendingPod{pendingOf("high-alignment", reqHighAlignment), pendingOf("low-alignment", reqLowAlignment)},
		Completed: []definition.CompletedPod{
			completedOf(reqHighAlignment, 100*time.Second),
			completedOf(reqLowAlignment, 1*time.Second),
		},
	}

	decisions := schedule(t, s)
	if len(decisions) != 1 {
		t.Fatalf("got %d decisions, want 1 (the node has room for only one of the two requests): %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("low-alignment") {
		t.Errorf("placed %v, want the low-alignment pod (its much smaller estimated work wins once ε·p is subtracted)", got)
	}
}

func TestSchedule_GreedilyFillsANodeWithEveryPodThatFits(t *testing.T) {
	s := definition.ClusterState{
		Nodes:   []definition.Node{nodeOf("n", 1000, 0)},
		Pending: []definition.PendingPod{pendingOf("a", podRequest{milliCPU: 300}), pendingOf("b", podRequest{milliCPU: 300})},
	}

	decisions := schedule(t, s)
	if len(decisions) != 2 {
		t.Fatalf("got %d decisions, want 2 (both pods fit on the node together): %+v", len(decisions), decisions)
	}
	placedPods := map[definition.PodKey]bool{bindOf(t, decisions[0]).Pod: true, bindOf(t, decisions[1]).Pod: true}
	if !placedPods[podKey("a")] || !placedPods[podKey("b")] {
		t.Errorf("placed pods = %v, want both a and b", placedPods)
	}
}

func TestSchedule_VisitsNodesInTheGivenOrder(t *testing.T) {
	req := podRequest{milliCPU: 300}
	s := definition.ClusterState{
		Nodes:   []definition.Node{nodeOf("node-a", 300, 0), nodeOf("node-b", 600, 0)},
		Pending: []definition.PendingPod{pendingOf("x", req), pendingOf("y", req)},
	}

	decisions := schedule(t, s)
	if len(decisions) != 2 {
		t.Fatalf("got %d decisions, want 2: %+v", len(decisions), decisions)
	}
	nodeCounts := map[string]int{}
	for _, d := range decisions {
		nodeCounts[bindOf(t, d).Node]++
	}
	if nodeCounts["node-a"] != 1 || nodeCounts["node-b"] != 1 {
		t.Errorf("decisions per node = %v, want exactly one pod on each (node-a, visited first, takes one off node-b's hands)", nodeCounts)
	}
}

func TestSchedule_EstimatesDurationAsMedianOfSameShapeCompletions(t *testing.T) {
	reqA := podRequest{milliCPU: 500}
	reqB := podRequest{milliCPU: 501}
	s := definition.ClusterState{
		Nodes:   []definition.Node{nodeOf("n", 1000, 0)},
		Pending: []definition.PendingPod{pendingOf("a", reqA), pendingOf("b", reqB)},
		Completed: []definition.CompletedPod{
			completedOf(reqA, 1*time.Second),
			completedOf(reqA, 1*time.Second),
			completedOf(reqA, 1000*time.Second),
			completedOf(reqB, 5*time.Second),
			completedOf(reqB, 5*time.Second),
			completedOf(reqB, 6*time.Second),
		},
	}

	decisions := schedule(t, s)
	if len(decisions) != 1 {
		t.Fatalf("got %d decisions, want 1: %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("a") {
		t.Errorf("placed %v, want pod a (median duration 1s beats pod b's median 5s once weighed by ε, unlike with the mean, which would pick b)", got)
	}
}

func TestSchedule_FallsBackToTheMedianOfAllCompletionsWhenNoneSharesTheShape(t *testing.T) {
	reqUnmatched := podRequest{milliCPU: 600}
	reqMatched := podRequest{milliCPU: 100}
	shapeOfNoPendingPod := podRequest{milliCPU: 999}
	s := definition.ClusterState{
		Nodes:   []definition.Node{nodeOf("n", 1000, 0)},
		Pending: []definition.PendingPod{pendingOf("unmatched", reqUnmatched), pendingOf("matched", reqMatched)},
		Completed: []definition.CompletedPod{
			completedOf(reqMatched, 1*time.Second),
			completedOf(shapeOfNoPendingPod, 50*time.Second),
			completedOf(shapeOfNoPendingPod, 60*time.Second),
			completedOf(shapeOfNoPendingPod, 70*time.Second),
		},
	}

	decisions := schedule(t, s)
	if len(decisions) != 2 {
		t.Fatalf("got %d decisions, want 2 (both requests fit the node together): %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("matched") {
		t.Errorf("first round placed %v, want the matched pod (the unmatched pod's fallback estimated work of 36 outweighs its higher alignment)", got)
	}
}

func TestSchedule_TreatsNoCompletionsAsZeroRemainingWork(t *testing.T) {
	s := definition.ClusterState{
		Nodes:   []definition.Node{nodeOf("n", 1000, 0)},
		Pending: []definition.PendingPod{pendingOf("high", podRequest{milliCPU: 600}), pendingOf("low", podRequest{milliCPU: 300})},
	}

	decisions := schedule(t, s)
	if len(decisions) != 2 {
		t.Fatalf("got %d decisions, want 2: %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("high") {
		t.Errorf("first round placed %v, want the higher-alignment pod (no completions means every p is 0)", got)
	}
}

func TestSchedule_BreaksATieByEarlierSubmissionOrder(t *testing.T) {
	req := podRequest{milliCPU: 500}
	s := definition.ClusterState{
		Nodes:   []definition.Node{nodeOf("n", 500, 0)},
		Pending: []definition.PendingPod{pendingOf("earlier", req), pendingOf("later", req)},
	}

	decisions := schedule(t, s)
	if len(decisions) != 1 {
		t.Fatalf("got %d decisions, want 1 (the node has room for only one): %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("earlier") {
		t.Errorf("placed %v, want the earlier-submitted pod (tied scores break by submission order)", got)
	}
}

func TestSchedule_EstimatesDurationByShapeIgnoringMemory(t *testing.T) {
	const memoryNegligibleNextToTheRequests = 1_000_000
	node := nodeOf("n", 1000, memoryNegligibleNextToTheRequests)
	reqC := podRequest{milliCPU: 500, memoryBytes: 10}
	sameShapeA := podRequest{milliCPU: 500, memoryBytes: 1}
	sameShapeB := podRequest{milliCPU: 500, memoryBytes: 2}
	reqE := podRequest{milliCPU: 200, memoryBytes: 77}
	shapeOfNoPendingPod := podRequest{milliCPU: 999}
	const muchLongerThanTheSameShapeDurations = 1000 * time.Second
	s := definition.ClusterState{
		Nodes:   []definition.Node{node},
		Pending: []definition.PendingPod{pendingOf("c", reqC), pendingOf("e", reqE)},
		Completed: []definition.CompletedPod{
			completedOf(sameShapeA, 1*time.Second),
			completedOf(sameShapeB, 1*time.Second),
			completedOf(reqE, 2*time.Second),
			completedOf(shapeOfNoPendingPod, muchLongerThanTheSameShapeDurations),
			completedOf(shapeOfNoPendingPod, muchLongerThanTheSameShapeDurations),
			completedOf(shapeOfNoPendingPod, muchLongerThanTheSameShapeDurations),
		},
	}

	decisions := schedule(t, s)
	if len(decisions) != 2 {
		t.Fatalf("got %d decisions, want 2 (both requests fit the node together): %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("c") {
		t.Errorf("first round placed %v, want pod c (its same-shape completions, 1s each, must be used despite differing in memory; using the all-completions fallback instead would make e win)", got)
	}
}

func TestSchedule_DeviceRequestDimensionDecidesAlignmentRanking(t *testing.T) {
	reqLowGPU := podRequest{milliCPU: 900}
	reqHighGPU := podRequest{milliCPU: 100, gpuMilli: 1000, gpuCount: 2}
	s := definition.ClusterState{
		Nodes: []definition.Node{nodeOf("n", 1000, 0, 1000, 1000)},
		Pending: []definition.PendingPod{
			pendingOf("lowGPU", reqLowGPU),
			pendingOf("highGPU", reqHighGPU),
		},
	}

	decisions := schedule(t, s)
	if len(decisions) != 2 {
		t.Fatalf("got %d decisions, want 2 (both fit the node together, 100+900 CPU): %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("highGPU") {
		t.Errorf("first round placed %v, want highGPU (its full-node device request gives it much higher alignment than lowGPU's CPU-only request, despite being submitted second)", got)
	}
}

func TestSchedule_MemoryRequestDimensionDecidesAlignmentRanking(t *testing.T) {
	reqLowMem := podRequest{milliCPU: 900}
	reqHighMem := podRequest{milliCPU: 100, memoryBytes: 2000}
	s := definition.ClusterState{
		Nodes:   []definition.Node{nodeOf("n", 1000, 2000)},
		Pending: []definition.PendingPod{pendingOf("lowMem", reqLowMem), pendingOf("highMem", reqHighMem)},
	}

	decisions := schedule(t, s)
	if len(decisions) != 2 {
		t.Fatalf("got %d decisions, want 2 (both fit the node together, 100+900 CPU): %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("highMem") {
		t.Errorf("first round placed %v, want highMem (its full-node memory request gives it much higher alignment than lowMem's CPU-only request, despite being submitted second)", got)
	}
}

func TestSchedule_DeviceRequestDimensionDecidesRemainingWorkRanking(t *testing.T) {
	node := nodeOf("n", 1000, 0, 1000, 1000, 1000, 1000, 1000, 0, 0, 0, 0, 0)
	reqManyGPUs := podRequest{milliCPU: 500, gpuMilli: 200, gpuCount: 4}
	reqOneGPU := podRequest{milliCPU: 500, gpuMilli: 600, gpuCount: 1}
	s := definition.ClusterState{
		Nodes:   []definition.Node{node},
		Pending: []definition.PendingPod{pendingOf("manyGPUs", reqManyGPUs), pendingOf("oneGPU", reqOneGPU)},
		Completed: []definition.CompletedPod{
			completedOf(reqManyGPUs, 10*time.Second),
			completedOf(reqOneGPU, 10*time.Second),
		},
	}

	decisions := schedule(t, s)
	if len(decisions) != 2 {
		t.Fatalf("got %d decisions, want 2 (500+500 CPU fits, and 4 of the 5 idle devices are still idle after oneGPU shares one): %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("oneGPU") {
		t.Errorf("first round placed %v, want oneGPU (manyGPUs' request spans 4 devices, so its remaining work outweighs its higher alignment and earlier submission)", got)
	}
}

func TestSchedule_MemoryRequestDimensionDecidesRemainingWorkRanking(t *testing.T) {
	node := nodeOf("n", 1000, 1000)
	node.Free = definition.NewResources(map[string]int64{"cpu": 1000, "memory": 100})
	reqHighMemory := podRequest{milliCPU: 400, memoryBytes: 100}
	reqNoMemory := podRequest{milliCPU: 400}
	s := definition.ClusterState{
		Nodes:   []definition.Node{node},
		Pending: []definition.PendingPod{pendingOf("highMemory", reqHighMemory), pendingOf("noMemory", reqNoMemory)},
		Completed: []definition.CompletedPod{
			completedOf(podRequest{milliCPU: 400}, 10*time.Second),
		},
	}

	decisions := schedule(t, s)
	if len(decisions) != 2 {
		t.Fatalf("got %d decisions, want 2 (400+400 CPU and 100+0 memory both fit): %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("noMemory") {
		t.Errorf("first round placed %v, want noMemory (highMemory's memory request makes its remaining work outweigh its higher alignment and earlier submission)", got)
	}
}

func TestSchedule_KeepsAPodsNodeSelector(t *testing.T) {
	nodeA := nodeOf("node-a", 1000, 0)
	nodeA.Labels = map[string]string{"zone": "a"}
	nodeB := nodeOf("node-b", 1000, 0)
	nodeB.Labels = map[string]string{"zone": "b"}
	pod := pendingOf("zoned", podRequest{milliCPU: 100})
	pod.NodeSelector = map[string]string{"zone": "b"}
	s := definition.ClusterState{Nodes: []definition.Node{nodeA, nodeB}, Pending: []definition.PendingPod{pod}}

	decisions := schedule(t, s)
	if len(decisions) != 1 {
		t.Fatalf("got %d decisions, want 1: %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Node; got != "node-b" {
		t.Errorf("placed on %q, want node-b (the zone the nodeSelector names)", got)
	}
}

type refusingAdapter struct{}

func (refusingAdapter) Kind() string { return "gpu" }
func (refusingAdapter) NodeKeys(*corev1.Node) (definition.Resources, error) {
	return definition.Resources{}, nil
}
func (refusingAdapter) RequestDetail(*corev1.Pod) (definition.RequestDetail, error) {
	return definition.RequestDetail{}, nil
}
func (refusingAdapter) Allocation(*corev1.Pod) (definition.Resources, error) {
	return definition.Resources{}, nil
}
func (refusingAdapter) Satisfies(definition.RequestDetail, definition.Resources) error {
	return fmt.Errorf("refused")
}
func (refusingAdapter) WriteAllocation(*corev1.Binding, definition.Resources) error { return nil }

func TestSchedule_AsksTheStatesAdaptersWhetherAnAllocationSatisfiesTheRequest(t *testing.T) {
	s := definition.ClusterState{
		Adapters: []definition.Adapter{refusingAdapter{}},
		Nodes:    []definition.Node{nodeOf("n", 1000, 0, 1000)},
		Pending:  []definition.PendingPod{pendingOf("p", podRequest{milliCPU: 100})},
	}

	if _, err := scheduleWith(s, alibaba.Adapter{}); err == nil {
		t.Errorf("Schedule returned no error although the adapter refuses the allocation")
	}
}

type slotAdapter struct {
	kind string
}

func (a slotAdapter) Kind() string { return a.kind }
func (slotAdapter) NodeKeys(*corev1.Node) (definition.Resources, error) {
	return definition.Resources{}, nil
}
func (slotAdapter) RequestDetail(*corev1.Pod) (definition.RequestDetail, error) {
	return definition.RequestDetail{}, nil
}
func (slotAdapter) Allocation(*corev1.Pod) (definition.Resources, error) {
	return definition.Resources{}, nil
}
func (slotAdapter) Satisfies(definition.RequestDetail, definition.Resources) error { return nil }
func (slotAdapter) WriteAllocation(*corev1.Binding, definition.Resources) error    { return nil }

func (a slotAdapter) Choose(free definition.Resources, detail definition.RequestDetail) (definition.Resources, bool, error) {
	var want int
	if err := detail.Decode(&want); err != nil {
		return definition.Resources{}, false, err
	}
	var slots []int
	for _, name := range free.Names() {
		if kind, index, ok := adapter.ParseKey(name); ok && kind == a.kind {
			slots = append(slots, index)
		}
	}
	if len(slots) < want {
		return definition.Resources{}, false, nil
	}
	sort.Sort(sort.Reverse(sort.IntSlice(slots)))
	chosen := map[string]int64{}
	for _, index := range slots[:want] {
		chosen[adapter.Key(a.kind, index)] = 1
	}
	return definition.NewResources(chosen), true, nil
}

func slotsNode(name string, milliCPU int64, slots map[string]int) definition.Node {
	capacity := map[string]int64{"cpu": milliCPU}
	keyKinds := map[string]string{}
	for kind, count := range slots {
		for i := range count {
			key := adapter.Key(kind, i)
			capacity[key] = 1
			keyKinds[key] = kind
		}
	}
	return definition.NewNode(name, definition.NewResources(capacity), 10, keyKinds)
}

func slotsPod(t *testing.T, name string, milliCPU int64, asks map[string]int) definition.PendingPod {
	t.Helper()
	details := map[string]definition.RequestDetail{}
	for kind, n := range asks {
		d, err := definition.NewRequestDetail(n)
		if err != nil {
			t.Fatal(err)
		}
		details[kind] = d
	}
	return definition.PendingPod{Key: podKey(name), Request: definition.NewResources(map[string]int64{"cpu": milliCPU}), Details: details}
}

func TestSchedule_PlacesAPodOnTheKeysItsAdapterChooses(t *testing.T) {
	s := definition.ClusterState{
		Nodes:   []definition.Node{slotsNode("n", 1000, map[string]int{"fpga": 3})},
		Pending: []definition.PendingPod{slotsPod(t, "p", 100, map[string]int{"fpga": 2})},
	}

	decisions, err := scheduleWith(s, slotAdapter{kind: "fpga"})
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 1 {
		t.Fatalf("got %d decisions, want 1: %+v", len(decisions), decisions)
	}
	want := definition.NewResources(map[string]int64{"fpga#1": 1, "fpga#2": 1})
	if got := bindOf(t, decisions[0]).Allocation; got != want {
		t.Errorf("Allocation = %v, want %v (the two highest slots, as slotAdapter chooses)", got, want)
	}
}

func TestSchedule_PlacesAPodAskingForTwoKindsOnWhatEachAdapterChooses(t *testing.T) {
	s := definition.ClusterState{
		Nodes:   []definition.Node{slotsNode("n", 1000, map[string]int{"fpga": 2, "tpu": 2})},
		Pending: []definition.PendingPod{slotsPod(t, "p", 100, map[string]int{"fpga": 1, "tpu": 1})},
	}

	decisions, err := scheduleWith(s, slotAdapter{kind: "fpga"}, slotAdapter{kind: "tpu"})
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 1 {
		t.Fatalf("got %d decisions, want 1: %+v", len(decisions), decisions)
	}
	want := definition.NewResources(map[string]int64{"fpga#1": 1, "tpu#1": 1})
	if got := bindOf(t, decisions[0]).Allocation; got != want {
		t.Errorf("Allocation = %v, want %v", got, want)
	}
}

func TestSchedule_LeavesAPodPendingWhenOneOfItsKindsCannotBeSupplied(t *testing.T) {
	s := definition.ClusterState{
		Nodes:   []definition.Node{slotsNode("n", 1000, map[string]int{"fpga": 2, "tpu": 1})},
		Pending: []definition.PendingPod{slotsPod(t, "p", 100, map[string]int{"fpga": 1, "tpu": 2})},
	}

	decisions, err := scheduleWith(s, slotAdapter{kind: "fpga"}, slotAdapter{kind: "tpu"})
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 0 {
		t.Errorf("got %d decisions, want 0 (the node has one tpu slot, the Pod asks for two): %+v", len(decisions), decisions)
	}
}

func TestSchedule_FailsOnARequestForAKindItHasNoAdapterFor(t *testing.T) {
	s := definition.ClusterState{
		Nodes:   []definition.Node{slotsNode("n", 1000, map[string]int{"fpga": 1})},
		Pending: []definition.PendingPod{slotsPod(t, "p", 100, map[string]int{"fpga": 1})},
	}

	if _, err := scheduleWith(s, slotAdapter{kind: "tpu"}); err == nil {
		t.Error("Schedule returned no error for a request of a kind with no adapter")
	}
}

func TestSchedule_WeighsTheTotalOfEachKindsKeysInAlignment(t *testing.T) {
	s := definition.ClusterState{
		Nodes: []definition.Node{slotsNode("n", 1000, map[string]int{"fpga": 4})},
		Pending: []definition.PendingPod{
			slotsPod(t, "cpu-heavy", 600, nil),
			slotsPod(t, "slot-heavy", 100, map[string]int{"fpga": 4}),
		},
	}

	decisions, err := scheduleWith(s, slotAdapter{kind: "fpga"})
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 2 {
		t.Fatalf("got %d decisions, want 2: %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("slot-heavy") {
		t.Errorf("first round placed %v, want slot-heavy (all 4 free slots asked for outweighs 0.6 of the CPU)", got)
	}
}

type failingChooseAdapter struct{ slotAdapter }

func (failingChooseAdapter) Choose(definition.Resources, definition.RequestDetail) (definition.Resources, bool, error) {
	return definition.Resources{}, false, fmt.Errorf("cannot read the keys")
}

func TestSchedule_FailsWhenTheAdaptersChooseFails(t *testing.T) {
	s := definition.ClusterState{
		Nodes:   []definition.Node{slotsNode("n", 1000, map[string]int{"fpga": 1})},
		Pending: []definition.PendingPod{slotsPod(t, "p", 100, map[string]int{"fpga": 1})},
	}

	if _, err := scheduleWith(s, failingChooseAdapter{slotAdapter{kind: "fpga"}}); err == nil {
		t.Error("Schedule returned no error although the adapter's Choose failed")
	}
}

func TestSchedule_DoesNotGiveTheSameKeyToTwoPodsOfOneRound(t *testing.T) {
	s := definition.ClusterState{
		Nodes: []definition.Node{slotsNode("n", 1000, map[string]int{"fpga": 1})},
		Pending: []definition.PendingPod{
			slotsPod(t, "first", 100, map[string]int{"fpga": 1}),
			slotsPod(t, "second", 100, map[string]int{"fpga": 1}),
		},
	}

	decisions, err := scheduleWith(s, slotAdapter{kind: "fpga"})
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 1 {
		t.Fatalf("got %d decisions, want 1 (the node has one slot): %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("first") {
		t.Errorf("placed %v, want first", got)
	}
}

func TestSchedule_OffersTheNextPodOfARoundOnlyTheKeysThatRemain(t *testing.T) {
	s := definition.ClusterState{
		Nodes: []definition.Node{slotsNode("n", 1000, map[string]int{"fpga": 2})},
		Pending: []definition.PendingPod{
			slotsPod(t, "first", 100, map[string]int{"fpga": 1}),
			slotsPod(t, "second", 100, map[string]int{"fpga": 1}),
		},
	}

	decisions, err := scheduleWith(s, slotAdapter{kind: "fpga"})
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 2 {
		t.Fatalf("got %d decisions, want 2: %+v", len(decisions), decisions)
	}
	a, b := bindOf(t, decisions[0]).Allocation, bindOf(t, decisions[1]).Allocation
	if a == b {
		t.Errorf("both Pods were given %v, want different slots", a)
	}
}

func TestSchedule_WeighsEveryResourceTheNodeCountsInAlignment(t *testing.T) {
	capacity := definition.NewResources(map[string]int64{"cpu": 1000, "ephemeral-storage": 1000})
	node := definition.NewNode("n", capacity, 10, nil)
	pod := func(name string, storage int64) definition.PendingPod {
		return definition.PendingPod{Key: podKey(name), Request: definition.NewResources(map[string]int64{"cpu": 100, "ephemeral-storage": storage})}
	}
	s := definition.ClusterState{
		Nodes:   []definition.Node{node},
		Pending: []definition.PendingPod{pod("small-storage", 0), pod("large-storage", 900)},
	}

	decisions := schedule(t, s)
	if len(decisions) != 2 {
		t.Fatalf("got %d decisions, want 2: %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("large-storage") {
		t.Errorf("first round placed %v, want large-storage (its storage request raises its alignment)", got)
	}
}
