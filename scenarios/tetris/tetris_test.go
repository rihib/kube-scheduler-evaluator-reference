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

// podRequest is what a Pod asks for in a test: CPU, memory, and gpuCount devices of
// gpuMilli each, in the shape the evaluator hands a scheduler (the resources Kubernetes
// knows, and the "gpu" request detail as the shares of the GPUs asked for).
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

// completedOf builds a definition.CompletedPod of r that ran for duration, starting at
// time zero: a completed Pod's execution time is the span between the virtual times it
// started and finished.
func completedOf(r podRequest, duration time.Duration) definition.CompletedPod {
	start := time.Unix(0, 0)
	return definition.CompletedPod{Request: r.resources(), Details: r.details(), StartedAt: start, FinishedAt: start.Add(duration)}
}

// nodeOf builds a node with the given CPU and memory capacity, all of it free, and room
// for 10 Pods, and gpuFree devices: the device at index i holds gpuFree[i] free out of
// 1000.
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

// scheduleWith runs Tetris with adapters over s, which carries the same adapters unless
// it names its own.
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

// schedule runs Tetris with the Alibaba adapter, the one the pods of podRequest are
// written for.
func schedule(t *testing.T, s definition.ClusterState) []definition.Decision {
	t.Helper()
	decisions, err := scheduleWith(s, alibaba.Adapter{})
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	return decisions
}

// The Pod with the higher alignment (a) alone must lose to the Pod whose much smaller
// estimated remaining work (p) gives it the higher a − ε·p, once ε (the candidates' mean
// a over mean p) weighs p in.
func TestSchedule_PicksHigherAlignmentMinusEpsilonTimesWorkOverHigherAlignmentAlone(t *testing.T) {
	reqHighAlignment := podRequest{milliCPU: 600} // a = 0.6
	reqLowAlignment := podRequest{milliCPU: 500}  // a = 0.5, but far less estimated work
	s := definition.ClusterState{
		Nodes:   []definition.Node{nodeOf("n", 1000, 0)},
		Pending: []definition.PendingPod{pendingOf("high-alignment", reqHighAlignment), pendingOf("low-alignment", reqLowAlignment)},
		Completed: []definition.CompletedPod{
			completedOf(reqHighAlignment, 100*time.Second), // p = 0.6 * 100 = 60
			completedOf(reqLowAlignment, 1*time.Second),    // p = 0.5 * 1 = 0.5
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

// A node with room for two pending Pods must receive both, not just the one round's winner.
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

// s.Nodes is handed to Schedule already in name order. node-a has room for only one of
// the two equally-good pending Pods; node-b has room for both. Visiting node-a first must
// take exactly one of the two Pods off node-b's hands (one Pod lands on each node);
// visiting node-b first instead would place both Pods there, leaving node-a with nothing
// pending to place.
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

// The median (not the mean) of same-shape completions decides which of two same-sized,
// differently-shaped requests wins the first round, since using the mean instead would
// flip the winner.
func TestSchedule_EstimatesDurationAsMedianOfSameShapeCompletions(t *testing.T) {
	// The CPU differs by 1 millicore only to give the two requests distinct shapes.
	reqA := podRequest{milliCPU: 500}
	reqB := podRequest{milliCPU: 501}
	s := definition.ClusterState{
		Nodes:   []definition.Node{nodeOf("n", 1000, 0)},
		Pending: []definition.PendingPod{pendingOf("a", reqA), pendingOf("b", reqB)},
		Completed: []definition.CompletedPod{
			// median(1,1,1000) = 1s; mean would be ~334s
			completedOf(reqA, 1*time.Second),
			completedOf(reqA, 1*time.Second),
			completedOf(reqA, 1000*time.Second),
			// median(5,5,6) = 5s; mean would be ~5.33s
			completedOf(reqB, 5*time.Second),
			completedOf(reqB, 5*time.Second),
			completedOf(reqB, 6*time.Second),
		},
	}

	decisions := schedule(t, s)
	if len(decisions) != 1 {
		// 500 + 501 millicores do not both fit in 1000.
		t.Fatalf("got %d decisions, want 1: %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("a") {
		t.Errorf("placed %v, want pod a (median duration 1s beats pod b's median 5s once weighed by ε, unlike with the mean, which would pick b)", got)
	}
}

// A request whose shape never completed must still have its remaining work estimated from
// the overall completions, not treated as 0 work.
func TestSchedule_FallsBackToTheMedianOfAllCompletionsWhenNoneSharesTheShape(t *testing.T) {
	reqUnmatched := podRequest{milliCPU: 600} // no completion shares this shape
	reqMatched := podRequest{milliCPU: 100}   // its own shape has one completion (1s)
	otherShape := podRequest{milliCPU: 999}   // only used to populate "all" completions
	s := definition.ClusterState{
		Nodes:   []definition.Node{nodeOf("n", 1000, 0)},
		Pending: []definition.PendingPod{pendingOf("unmatched", reqUnmatched), pendingOf("matched", reqMatched)},
		Completed: []definition.CompletedPod{
			completedOf(reqMatched, 1*time.Second),
			// median across all completions (60s) is what reqUnmatched must fall back
			// to; if it were treated as 0 work instead, reqUnmatched would win round 1.
			completedOf(otherShape, 50*time.Second),
			completedOf(otherShape, 60*time.Second),
			completedOf(otherShape, 70*time.Second),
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

// With no completions at all, ranking falls back to alignment (a) alone, and must not
// divide by zero.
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

// Two pending Pods of the identical shape score identically, and only one fits the node,
// so the earlier-submitted one (first in s.Pending) must be the one placed.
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

// The "same shape" a completion's duration is grouped by is (CPU, device share, number of
// devices) only; memory does not take part. Two completions whose CPU matches candidate C
// but whose memory differs from C's (and from each other) must still count toward C's
// own-shape median; grouping by the whole request (memory included) would instead miss
// both and fall back to the median across every completion, including three unrelated
// decoys, which is a very different number and flips which of two candidates wins.
func TestSchedule_EstimatesDurationByShapeIgnoringMemory(t *testing.T) {
	// The node's memory is large relative to the requests' tiny memory values (1, 2, 10,
	// 77 bytes), so alignment's memory term stays negligible, keeping this test about
	// the shape key (ignoring memory), not about memory's own weight.
	node := nodeOf("n", 1000, 1_000_000)
	// C's own exact request never appears among the completions (its memory, 10, matches
	// none of sameShapeA/B's 1 and 2): grouping by shape (ignoring memory) must still use
	// sameShapeA/B's duration (median 1s), not the "all completions" fallback.
	reqC := podRequest{milliCPU: 500, memoryBytes: 10}
	sameShapeA := podRequest{milliCPU: 500, memoryBytes: 1}
	sameShapeB := podRequest{milliCPU: 500, memoryBytes: 2}
	// E's own exact shape does appear among the completions, so its estimate is the same
	// 2s under either grouping: a stable point of comparison.
	reqE := podRequest{milliCPU: 200, memoryBytes: 77}
	s := definition.ClusterState{
		Nodes:   []definition.Node{node},
		Pending: []definition.PendingPod{pendingOf("c", reqC), pendingOf("e", reqE)},
		Completed: []definition.CompletedPod{
			completedOf(sameShapeA, 1*time.Second),
			completedOf(sameShapeB, 1*time.Second),
			completedOf(reqE, 2*time.Second),
			// Decoys of an unrelated shape, at 1000s each: the "all completions" median
			// (1,1,2,1000,1000,1000 -> 501s) is wildly larger than the correct
			// same-shape median (1s). Falling back to it (wrongly, if memory were part of
			// the shape key) would flip the winner from C to E.
			completedOf(podRequest{milliCPU: 999}, 1000*time.Second),
			completedOf(podRequest{milliCPU: 999}, 1000*time.Second),
			completedOf(podRequest{milliCPU: 999}, 1000*time.Second),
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

// Alignment's device term (the total share, share times number of devices, normalized by
// node capacity and multiplied by the node's own free share) must meaningfully raise a
// multi-device candidate's score over a high-CPU one, not just the CPU term. With no
// completions (p = 0 for both, so ranking is by a alone), highGPU's 2-device request must
// win over lowGPU's much larger CPU request. Forgetting to multiply the share by the
// number of devices would halve the device term enough to flip the winner to lowGPU.
func TestSchedule_DeviceRequestDimensionDecidesAlignmentRanking(t *testing.T) {
	reqLowGPU := podRequest{milliCPU: 900} // high CPU term (0.9), no device
	reqHighGPU := podRequest{milliCPU: 100, gpuMilli: 1000, gpuCount: 2}
	s := definition.ClusterState{
		Nodes: []definition.Node{nodeOf("n", 1000, 0, 1000, 1000)},
		Pending: []definition.PendingPod{
			// lowGPU submitted first: if the device term were wrong (too small), it would
			// win on CPU alone instead of highGPU correctly winning on device alignment.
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

// The same case for alignment's memory term: highMem's full-node memory request must win
// over lowMem's high-CPU request, despite being submitted second. A memory term that were
// 0 (or otherwise did not scale with the request) would instead leave lowMem's larger CPU
// term on top.
func TestSchedule_MemoryRequestDimensionDecidesAlignmentRanking(t *testing.T) {
	reqLowMem := podRequest{milliCPU: 900} // high CPU term (0.9), no memory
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

// p sums the request's capacity-normalized resources, devices included (counted as share
// times number of devices), and multiplies by the estimated duration. Here manyGPUs has
// both the higher alignment and the earlier submission, so it can only lose by its larger
// p, which comes entirely from its device request spanning 4 devices.
//
// Numbers (CPU free factor 1.0 = 1000/1000, device free factor 0.5 = 5000/10000, both
// estimates 10s):
//
//	manyGPUs: 4 x 200 = 800 milli -> a = 0.5 + (800/10000)*0.5 = 0.54, p = (0.5 + 0.08)*10 = 5.8
//	oneGPU:   1 x 600 = 600 milli -> a = 0.5 + (600/10000)*0.5 = 0.53, p = (0.5 + 0.06)*10 = 5.6
//	ε = mean a / mean p = 0.535/5.7, so a − ε·p is −0.0044 for manyGPUs and +0.0044 for
//	oneGPU: oneGPU wins.
//
// Dropping p's device term (both p = 5) or dropping its number-of-devices factor
// (manyGPUs' share read as 200, below oneGPU's 600) both leave manyGPUs with the smaller
// or equal p on top of its higher alignment, flipping the winner to manyGPUs.
func TestSchedule_DeviceRequestDimensionDecidesRemainingWorkRanking(t *testing.T) {
	// Five idle devices and five fully taken ones.
	node := nodeOf("n", 1000, 0, 1000, 1000, 1000, 1000, 1000, 0, 0, 0, 0, 0)
	reqManyGPUs := podRequest{milliCPU: 500, gpuMilli: 200, gpuCount: 4}
	reqOneGPU := podRequest{milliCPU: 500, gpuMilli: 600, gpuCount: 1}
	s := definition.ClusterState{
		Nodes:   []definition.Node{node},
		Pending: []definition.PendingPod{pendingOf("manyGPUs", reqManyGPUs), pendingOf("oneGPU", reqOneGPU)},
		Completed: []definition.CompletedPod{
			// One completion per shape, same duration, so the two candidates differ in p
			// only through their device request, not through their estimates.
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

// The same case for p's memory term. Both candidates ask for the same CPU and no device,
// so they share a shape (memory is deliberately not part of it) and therefore the same
// 10s estimate; highMemory is submitted first and has the higher alignment, so it can only
// lose by the memory term of its p.
//
// Numbers (CPU free factor 1.0 = 1000/1000, memory free factor 0.1 = 100/1000):
//
//	highMemory: a = 0.4 + (100/1000)*0.1 = 0.41, p = (0.4 + 0.1)*10 = 5
//	noMemory:   a = 0.4,                         p = 0.4*10 = 4
//	ε = 0.405/4.5 = 0.09, so a − ε·p is −0.04 for highMemory and +0.04 for noMemory.
//
// With p's memory term dropped, both p are 4 and highMemory's higher alignment puts it
// on top instead.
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

// Tetris places a Pod only where definition.Apply accepts it, so a Pod whose nodeSelector
// the first node does not match goes to the node that does, though the first is visited first.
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

// refusingAdapter refuses every allocation, so a Pod is placed only if Tetris leaves the
// adapters' judgment out of its own.
type refusingAdapter struct{}

func (refusingAdapter) Kind() string             { return "gpu" }
func (refusingAdapter) OwnedResources() []string { return nil }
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

// Tetris decides what fits with the adapters of the state, as the evaluator's check of
// its decisions does: an allocation the adapter refuses is a bug of Tetris, not a Pod to
// skip.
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

// slotAdapter is an adapter that is not Alibaba's: its request detail is the number of
// slots asked for, and it chooses the highest-numbered free slots (one unit each), so a
// Pod lands where only this adapter, not Tetris, would put it.
type slotAdapter struct {
	kind string
}

func (a slotAdapter) Kind() string           { return a.kind }
func (slotAdapter) OwnedResources() []string { return nil }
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

// slotsNode is a node of milliCPU and, for each kind, as many one-unit keys as the count.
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

// slotsPod is a Pod asking for the given number of slots of each kind.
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

// Which keys a Pod takes is the adapter's choice: Tetris puts the Pod on the keys the
// adapter of the request's kind names, whatever way that adapter picks them.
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

// A Pod asking for two kinds takes the keys each kind's own adapter chooses.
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

// One kind the node cannot supply keeps the whole Pod pending, though the other kind fits.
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

// A request for a kind that none of Tetris's adapters is for is a mistake of the run's
// set-up, not a Pod to leave pending.
func TestSchedule_FailsOnARequestForAKindItHasNoAdapterFor(t *testing.T) {
	s := definition.ClusterState{
		Nodes:   []definition.Node{slotsNode("n", 1000, map[string]int{"fpga": 1})},
		Pending: []definition.PendingPod{slotsPod(t, "p", 100, map[string]int{"fpga": 1})},
	}

	if _, err := scheduleWith(s, slotAdapter{kind: "tpu"}); err == nil {
		t.Error("Schedule returned no error for a request of a kind with no adapter")
	}
}

// The total of a kind's keys is a dimension of alignment, like CPU: of two Pods that
// both fit, the one asking for more of the node's free slots goes first (here, the later
// submitted one, which has the smaller CPU request and so can only win by its slots).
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

// failingChooseAdapter is a slotAdapter whose Choose fails.
type failingChooseAdapter struct{ slotAdapter }

func (failingChooseAdapter) Choose(definition.Resources, definition.RequestDetail) (definition.Resources, bool, error) {
	return definition.Resources{}, false, fmt.Errorf("cannot read the keys")
}

// An error from an adapter's Choose fails Schedule, instead of leaving the Pod pending
// as if the node had nothing to give.
func TestSchedule_FailsWhenTheAdaptersChooseFails(t *testing.T) {
	s := definition.ClusterState{
		Nodes:   []definition.Node{slotsNode("n", 1000, map[string]int{"fpga": 1})},
		Pending: []definition.PendingPod{slotsPod(t, "p", 100, map[string]int{"fpga": 1})},
	}

	if _, err := scheduleWith(s, failingChooseAdapter{slotAdapter{kind: "fpga"}}); err == nil {
		t.Error("Schedule returned no error although the adapter's Choose failed")
	}
}

// Within one Schedule, the keys a Pod takes are no longer free for the next Pod placed on
// the same node: with one slot and two Pods that each want it, only one is placed.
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

// The next Pod of the round is offered the keys that remain: two Pods that each want one
// of two slots get different ones.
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

// Every resource the node counts is a dimension of alignment, not only CPU and memory: of
// two Pods asking for the same CPU, the one asking for most of the node's ephemeral
// storage goes first though it was submitted second.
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
