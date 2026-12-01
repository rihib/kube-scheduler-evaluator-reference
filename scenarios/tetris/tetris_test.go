package tetris

import (
	"context"
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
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

// completedOf builds a definition.CompletedPod of req that ran for duration, starting
// at time zero (units/U06.md Implementation Decisions: "完了した Pod の実行時間は、
// 状態の写しの、開始と終了の仮想時刻から求める").
func completedOf(req definition.Request, duration time.Duration) definition.CompletedPod {
	start := time.Unix(0, 0)
	return definition.CompletedPod{Request: req, StartedAt: start, FinishedAt: start.Add(duration)}
}

// TestSchedule_PicksHigherAlignmentMinusEpsilonTimesWorkOverHigherAlignmentAlone covers
// units/U06.md Implementation Decisions "a − ε·p が最大のものを置く": the Pod with the
// higher alignment (a) alone must lose to the Pod whose much smaller estimated
// remaining work (p) gives it the higher a − ε·p, once ε (the candidates' mean a over
// mean p) weighs p in.
func TestSchedule_PicksHigherAlignmentMinusEpsilonTimesWorkOverHigherAlignmentAlone(t *testing.T) {
	node := definition.Node{
		Name:     "n",
		Capacity: definition.Resources{MilliCPU: 1000},
		Free:     definition.Resources{MilliCPU: 1000},
		FreePods: 10,
	}
	reqHighAlignment := definition.Request{MilliCPU: 600} // a = 0.6
	reqLowAlignment := definition.Request{MilliCPU: 500}  // a = 0.5, but far less estimated work

	s := definition.ClusterState{
		Nodes: []definition.Node{node},
		Pending: []definition.PendingPod{
			{Key: podKey("high-alignment"), Request: reqHighAlignment},
			{Key: podKey("low-alignment"), Request: reqLowAlignment},
		},
		Completed: []definition.CompletedPod{
			completedOf(reqHighAlignment, 100*time.Second), // p = 0.6 * 100 = 60
			completedOf(reqLowAlignment, 1*time.Second),    // p = 0.5 * 1 = 0.5
		},
	}

	decisions, err := Scheduler{}.Schedule(context.Background(), s)
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 1 {
		t.Fatalf("got %d decisions, want 1 (the node has room for only one of the two requests): %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("low-alignment") {
		t.Errorf("placed %v, want the low-alignment pod (its much smaller estimated work wins once ε·p is subtracted)", got)
	}
}

// TestSchedule_GreedilyFillsANodeWithEveryPodThatFits covers units/U06.md
// Implementation Decisions "入る Pod が無くなるまで繰り返す": a node with room for two
// pending Pods must receive both, not just the one round's winner.
func TestSchedule_GreedilyFillsANodeWithEveryPodThatFits(t *testing.T) {
	node := definition.Node{
		Name:     "n",
		Capacity: definition.Resources{MilliCPU: 1000},
		Free:     definition.Resources{MilliCPU: 1000},
		FreePods: 10,
	}
	s := definition.ClusterState{
		Nodes: []definition.Node{node},
		Pending: []definition.PendingPod{
			{Key: podKey("a"), Request: definition.Request{MilliCPU: 300}},
			{Key: podKey("b"), Request: definition.Request{MilliCPU: 300}},
		},
	}

	decisions, err := Scheduler{}.Schedule(context.Background(), s)
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 2 {
		t.Fatalf("got %d decisions, want 2 (both pods fit on the node together): %+v", len(decisions), decisions)
	}
	placedPods := map[definition.PodKey]bool{bindOf(t, decisions[0]).Pod: true, bindOf(t, decisions[1]).Pod: true}
	if !placedPods[podKey("a")] || !placedPods[podKey("b")] {
		t.Errorf("placed pods = %v, want both a and b", placedPods)
	}
}

// TestSchedule_VisitsNodesInTheGivenOrder covers units/U06.md Implementation Decisions
// "ノードを名前の順に回る": s.Nodes is handed to Schedule already in name order
// (definition.ClusterState's own doc comment). node-a has room for only one of the two
// equally-good pending Pods; node-b has room for both. Visiting node-a first must take
// exactly one of the two Pods off node-b's hands (one Pod lands on each node); visiting
// node-b first instead would place both Pods there (node-b alone has room for both),
// leaving node-a with nothing pending to place.
func TestSchedule_VisitsNodesInTheGivenOrder(t *testing.T) {
	nodeA := definition.Node{Name: "node-a", Capacity: definition.Resources{MilliCPU: 300}, Free: definition.Resources{MilliCPU: 300}, FreePods: 10}
	nodeB := definition.Node{Name: "node-b", Capacity: definition.Resources{MilliCPU: 600}, Free: definition.Resources{MilliCPU: 600}, FreePods: 10}
	req := definition.Request{MilliCPU: 300}
	s := definition.ClusterState{
		Nodes: []definition.Node{nodeA, nodeB}, // already in name order
		Pending: []definition.PendingPod{
			{Key: podKey("x"), Request: req},
			{Key: podKey("y"), Request: req},
		},
	}

	decisions, err := Scheduler{}.Schedule(context.Background(), s)
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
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

// TestSchedule_SharesAGPUAtItsBestFitIndex covers units/U06.md's "何枚目に置くか" for a
// request sharing less than one GPU: among the GPUs with enough free share, the one
// left with the smallest sufficient free share (best-fit) is chosen.
func TestSchedule_SharesAGPUAtItsBestFitIndex(t *testing.T) {
	node := definition.Node{
		Name:     "n",
		Capacity: definition.Resources{GPUMilli: 2000},
		Free:     definition.Resources{GPUMilli: 1600},
		FreePods: 10,
		GPUs:     []definition.GPU{{Index: 0, FreeMilli: 700}, {Index: 1, FreeMilli: 900}},
	}
	s := definition.ClusterState{
		Nodes: []definition.Node{node},
		Pending: []definition.PendingPod{
			{Key: podKey("shared"), Request: definition.Request{GPUMilli: 500, GPUCount: 1}},
		},
	}

	decisions, err := Scheduler{}.Schedule(context.Background(), s)
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 1 {
		t.Fatalf("got %d decisions, want 1: %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).GPUIndexes; len(got) != 1 || got[0] != 0 {
		t.Errorf("GPUIndexes = %v, want [0] (GPU 0's 700 free is the smallest that still fits 500)", got)
	}
}

// TestSchedule_TakesLowestIndexedIdleGPUsForAWholeGPURequest covers units/U06.md's
// "何枚目に置くか" for a request asking for one or more whole GPUs: the lowest-indexed
// fully idle GPUs are taken, regardless of any partially-free GPU.
func TestSchedule_TakesLowestIndexedIdleGPUsForAWholeGPURequest(t *testing.T) {
	node := definition.Node{
		Name:     "n",
		Capacity: definition.Resources{GPUMilli: 3000},
		Free:     definition.Resources{GPUMilli: 2500},
		FreePods: 10,
		GPUs: []definition.GPU{
			{Index: 0, FreeMilli: 1000},
			{Index: 1, FreeMilli: 1000},
			{Index: 2, FreeMilli: 500},
		},
	}
	s := definition.ClusterState{
		Nodes: []definition.Node{node},
		Pending: []definition.PendingPod{
			{Key: podKey("whole"), Request: definition.Request{GPUMilli: 1000, GPUCount: 2}},
		},
	}

	decisions, err := Scheduler{}.Schedule(context.Background(), s)
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 1 {
		t.Fatalf("got %d decisions, want 1: %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).GPUIndexes; len(got) != 2 || got[0] != 0 || got[1] != 1 {
		t.Errorf("GPUIndexes = %v, want [0 1] (the two lowest-indexed idle GPUs)", got)
	}
}

// TestSchedule_EstimatesDurationAsMedianOfSameShapeCompletions covers units/U06.md
// Implementation Decisions "要求の形が同じ Pod のうち、その時点までに完了したものの
// 実行時間の中央値を使う": the median (not the mean) of same-shape completions decides
// which of two same-sized, differently-shaped (by memory, which this node ignores)
// requests wins the first round, since using the mean instead would flip the winner.
func TestSchedule_EstimatesDurationAsMedianOfSameShapeCompletions(t *testing.T) {
	node := definition.Node{
		Name:     "n",
		Capacity: definition.Resources{MilliCPU: 1000},
		Free:     definition.Resources{MilliCPU: 1000},
		FreePods: 10,
	}
	// GPUMilli differs only to give the two requests distinct shapes (map keys);
	// GPUCount is 0, so it never contributes to a or p (totalGPUMilli multiplies by
	// GPUCount), nor to whether the request fits (definition.Node.Place only checks
	// GPUMilli when GPUCount > 0).
	reqA := definition.Request{MilliCPU: 500, GPUMilli: 1}
	reqB := definition.Request{MilliCPU: 500, GPUMilli: 2}
	s := definition.ClusterState{
		Nodes: []definition.Node{node},
		Pending: []definition.PendingPod{
			{Key: podKey("a"), Request: reqA},
			{Key: podKey("b"), Request: reqB},
		},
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

	decisions, err := Scheduler{}.Schedule(context.Background(), s)
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 2 {
		t.Fatalf("got %d decisions, want 2 (both requests fit the node together): %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("a") {
		t.Errorf("first round placed %v, want pod a (median duration 1s beats pod b's median 5s once weighed by ε, unlike with the mean, which would pick b)", got)
	}
}

// TestSchedule_FallsBackToTheMedianOfAllCompletionsWhenNoneSharesTheShape covers
// units/U06.md Implementation Decisions "同じ形の完了が無ければ、完了したすべての
// Pod の中央値を使う": a request whose shape never completed must still have its
// remaining work estimated from the overall completions, not treated as 0 work.
func TestSchedule_FallsBackToTheMedianOfAllCompletionsWhenNoneSharesTheShape(t *testing.T) {
	node := definition.Node{
		Name:     "n",
		Capacity: definition.Resources{MilliCPU: 1000},
		Free:     definition.Resources{MilliCPU: 1000},
		FreePods: 10,
	}
	reqUnmatched := definition.Request{MilliCPU: 600} // no completion shares this shape
	reqMatched := definition.Request{MilliCPU: 100}   // its own shape has one completion (1s)
	otherShape := definition.Request{MilliCPU: 999}   // only used to populate "all" completions

	s := definition.ClusterState{
		Nodes: []definition.Node{node},
		Pending: []definition.PendingPod{
			{Key: podKey("unmatched"), Request: reqUnmatched},
			{Key: podKey("matched"), Request: reqMatched},
		},
		Completed: []definition.CompletedPod{
			completedOf(reqMatched, 1*time.Second),
			// median across all completions (60s) is what reqUnmatched must fall back
			// to; if it were treated as 0 work instead, reqUnmatched would win round 1.
			completedOf(otherShape, 50*time.Second),
			completedOf(otherShape, 60*time.Second),
			completedOf(otherShape, 70*time.Second),
		},
	}

	decisions, err := Scheduler{}.Schedule(context.Background(), s)
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 2 {
		t.Fatalf("got %d decisions, want 2 (both requests fit the node together): %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("matched") {
		t.Errorf("first round placed %v, want the matched pod (the unmatched pod's fallback estimated work of 36 outweighs its higher alignment)", got)
	}
}

// TestSchedule_TreatsNoCompletionsAsZeroRemainingWork covers units/U06.md
// Implementation Decisions "どれも無ければ、p を 0 とする" and "p̄ が 0 のときは
// ε・p を 0 とする": with no completions at all, ranking falls back to alignment (a)
// alone, and must not divide by zero.
func TestSchedule_TreatsNoCompletionsAsZeroRemainingWork(t *testing.T) {
	node := definition.Node{
		Name:     "n",
		Capacity: definition.Resources{MilliCPU: 1000},
		Free:     definition.Resources{MilliCPU: 1000},
		FreePods: 10,
	}
	s := definition.ClusterState{
		Nodes: []definition.Node{node},
		Pending: []definition.PendingPod{
			{Key: podKey("high"), Request: definition.Request{MilliCPU: 600}},
			{Key: podKey("low"), Request: definition.Request{MilliCPU: 300}},
		},
	}

	decisions, err := Scheduler{}.Schedule(context.Background(), s)
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 2 {
		t.Fatalf("got %d decisions, want 2: %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("high") {
		t.Errorf("first round placed %v, want the higher-alignment pod (no completions means every p is 0)", got)
	}
}

// TestSchedule_BreaksATieByEarlierSubmissionOrder covers units/U06.md Implementation
// Decisions "同点は、投入の順の早いものを選ぶ": two pending Pods of the identical shape
// score identically, and only one fits the node, so the earlier-submitted one (first in
// s.Pending) must be the one placed.
func TestSchedule_BreaksATieByEarlierSubmissionOrder(t *testing.T) {
	node := definition.Node{
		Name:     "n",
		Capacity: definition.Resources{MilliCPU: 500},
		Free:     definition.Resources{MilliCPU: 500},
		FreePods: 10,
	}
	req := definition.Request{MilliCPU: 500}
	s := definition.ClusterState{
		Nodes: []definition.Node{node},
		Pending: []definition.PendingPod{
			{Key: podKey("earlier"), Request: req},
			{Key: podKey("later"), Request: req},
		},
	}

	decisions, err := Scheduler{}.Schedule(context.Background(), s)
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 1 {
		t.Fatalf("got %d decisions, want 1 (the node has room for only one): %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("earlier") {
		t.Errorf("placed %v, want the earlier-submitted pod (tied scores break by submission order)", got)
	}
}

// TestSchedule_EstimatesDurationByShapeIgnoringMemory covers spec.md's 決まり 4: the
// "same shape" a completion's duration is grouped by is (CPU, GPU の割合, GPU の枚数)
// only — memory does not take part. Two completions whose MilliCPU/GPUMilli/GPUCount
// match candidate C but whose MemoryBytes differs from C's (and from each other) must
// still count toward C's own-shape median; grouping by the full definition.Request
// (MemoryBytes included) would instead miss both and fall back to the median across
// every completion, including two unrelated decoys, which is a very different number
// and flips which of two candidates wins.
func TestSchedule_EstimatesDurationByShapeIgnoringMemory(t *testing.T) {
	node := definition.Node{
		Name: "n",
		// MemoryBytes capacity/free is large relative to the requests' tiny memory
		// values (1, 2, 10, 77 bytes) so definition.Node.Place's memory fit check
		// passes and alignment's own memory term stays negligible, keeping this test
		// about the shape key (ignoring memory), not about memory's own weight.
		Capacity: definition.Resources{MilliCPU: 1000, MemoryBytes: 1_000_000},
		Free:     definition.Resources{MilliCPU: 1000, MemoryBytes: 1_000_000},
		FreePods: 10,
	}
	// C's own exact Request never appears among the completions (its MemoryBytes, 10,
	// matches none of sameShapeA/B's 1 and 2): grouping by shape (ignoring memory) must
	// still use sameShapeA/B's duration (median 1s), not the "all completions" fallback.
	reqC := definition.Request{MilliCPU: 500, MemoryBytes: 10}
	sameShapeA := definition.Request{MilliCPU: 500, MemoryBytes: 1}
	sameShapeB := definition.Request{MilliCPU: 500, MemoryBytes: 2}
	// E's own exact shape does appear among the completions, so its estimate is the
	// same 2s under either grouping — a stable point of comparison.
	reqE := definition.Request{MilliCPU: 200, MemoryBytes: 77}

	s := definition.ClusterState{
		Nodes: []definition.Node{node},
		Pending: []definition.PendingPod{
			{Key: podKey("c"), Request: reqC},
			{Key: podKey("e"), Request: reqE},
		},
		Completed: []definition.CompletedPod{
			completedOf(sameShapeA, 1*time.Second),
			completedOf(sameShapeB, 1*time.Second),
			completedOf(reqE, 2*time.Second),
			// Decoys of an unrelated shape: enough of them, at 1000s each, that the
			// "all completions" median (6 durations: 1,1,2,1000,1000,1000 -> average
			// of the two middle, 501s) is wildly larger than the correct same-shape
			// median (1s). Falling back to it (wrongly, if memory were part of the
			// shape key) would flip the winner from C to E.
			completedOf(definition.Request{MilliCPU: 999}, 1000*time.Second),
			completedOf(definition.Request{MilliCPU: 999}, 1000*time.Second),
			completedOf(definition.Request{MilliCPU: 999}, 1000*time.Second),
		},
	}

	decisions, err := Scheduler{}.Schedule(context.Background(), s)
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 2 {
		t.Fatalf("got %d decisions, want 2 (both requests fit the node together): %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("c") {
		t.Errorf("first round placed %v, want pod c (its same-shape completions, 1s each, must be used despite differing in memory; using the all-completions fallback instead would make e win)", got)
	}
}

// TestSchedule_GPURequestDimensionDecidesAlignmentRanking covers units/U06.md
// Implementation Decisions "a（alignment）": alignment's GPU term (totalGPUMilli —
// GPUMilli times GPUCount — normalized by node capacity and multiplied by the node's
// own free share) must meaningfully raise a multi-GPU candidate's score over a
// high-CPU one, not just the CPU term. With no completions (p = 0 for both, so ranking
// is by a alone), highGPU's 2-GPU request must win over lowGPU's much larger CPU
// request. Forgetting to multiply GPUMilli by GPUCount (using req.GPUMilli alone) would
// halve the GPU term enough to flip the winner to lowGPU instead.
func TestSchedule_GPURequestDimensionDecidesAlignmentRanking(t *testing.T) {
	node := definition.Node{
		Name:     "n",
		Capacity: definition.Resources{MilliCPU: 1000, GPUMilli: 2000},
		Free:     definition.Resources{MilliCPU: 1000, GPUMilli: 2000},
		FreePods: 10,
		GPUs:     []definition.GPU{{Index: 0, FreeMilli: 1000}, {Index: 1, FreeMilli: 1000}},
	}
	reqLowGPU := definition.Request{MilliCPU: 900} // high CPU term (0.9), no GPU
	reqHighGPU := definition.Request{MilliCPU: 100, GPUMilli: 1000, GPUCount: 2}
	s := definition.ClusterState{
		Nodes: []definition.Node{node},
		Pending: []definition.PendingPod{
			// lowGPU submitted first: if the GPU term were wrong (too small), it would
			// win on CPU alone instead of highGPU correctly winning on GPU alignment.
			{Key: podKey("lowGPU"), Request: reqLowGPU},
			{Key: podKey("highGPU"), Request: reqHighGPU},
		},
	}

	decisions, err := Scheduler{}.Schedule(context.Background(), s)
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 2 {
		t.Fatalf("got %d decisions, want 2 (both fit the node together, 100+900 CPU): %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("highGPU") {
		t.Errorf("first round placed %v, want highGPU (its full-node GPU request gives it much higher alignment than lowGPU's CPU-only request, despite being submitted second)", got)
	}
}

// TestSchedule_MemoryRequestDimensionDecidesAlignmentRanking is the same case for
// alignment's memory term: highMem's full-node memory request must win over lowMem's
// high-CPU request, despite being submitted second. A memory term that were 0 (or
// otherwise did not scale with the request) would instead leave lowMem's larger CPU
// term on top.
func TestSchedule_MemoryRequestDimensionDecidesAlignmentRanking(t *testing.T) {
	node := definition.Node{
		Name:     "n",
		Capacity: definition.Resources{MilliCPU: 1000, MemoryBytes: 2000},
		Free:     definition.Resources{MilliCPU: 1000, MemoryBytes: 2000},
		FreePods: 10,
	}
	reqLowMem := definition.Request{MilliCPU: 900} // high CPU term (0.9), no memory
	reqHighMem := definition.Request{MilliCPU: 100, MemoryBytes: 2000}
	s := definition.ClusterState{
		Nodes: []definition.Node{node},
		Pending: []definition.PendingPod{
			{Key: podKey("lowMem"), Request: reqLowMem},
			{Key: podKey("highMem"), Request: reqHighMem},
		},
	}

	decisions, err := Scheduler{}.Schedule(context.Background(), s)
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 2 {
		t.Fatalf("got %d decisions, want 2 (both fit the node together, 100+900 CPU): %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("highMem") {
		t.Errorf("first round placed %v, want highMem (its full-node memory request gives it much higher alignment than lowMem's CPU-only request, despite being submitted second)", got)
	}
}

// TestSchedule_GPURequestDimensionDecidesRemainingWorkRanking covers units/U06.md
// Implementation Decisions "p（残りの仕事量）" for the GPU dimension: p sums the
// request's capacity-normalized resources — GPU included, counted as GPUMilli times
// GPUCount (totalGPUMilli) — and multiplies by the estimated duration. Here manyGPUs
// has both the higher alignment and the earlier submission, so it can only lose by its
// larger p, which comes entirely from its GPU request spanning 4 GPUs.
//
// Numbers (CPU free factor 1.0 = 1000/1000, GPU free factor 0.5 = 5000/10000, both
// estimates 10s):
//
//	manyGPUs: 4 x 200 = 800 GPU milli -> a = 0.5 + (800/10000)*0.5 = 0.54, p = (0.5 + 0.08)*10 = 5.8
//	oneGPU:   1 x 600 = 600 GPU milli -> a = 0.5 + (600/10000)*0.5 = 0.53, p = (0.5 + 0.06)*10 = 5.6
//	ε = mean a / mean p = 0.535/5.7, so a − ε·p is −0.0044 for manyGPUs and +0.0044 for
//	oneGPU: oneGPU wins.
//
// Dropping p's GPU term (both p = 5) or dropping its GPUCount factor (manyGPUs' GPU
// milli read as 200, below oneGPU's 600) both leave manyGPUs with the smaller or equal
// p on top of its higher alignment, flipping the winner to manyGPUs.
func TestSchedule_GPURequestDimensionDecidesRemainingWorkRanking(t *testing.T) {
	gpus := make([]definition.GPU, 0, 10)
	for i := 0; i < 5; i++ {
		gpus = append(gpus, definition.GPU{Index: i, FreeMilli: gpuCapacityMilli}) // idle
	}
	for i := 5; i < 10; i++ {
		gpus = append(gpus, definition.GPU{Index: i, FreeMilli: 0}) // fully taken
	}
	node := definition.Node{
		Name:     "n",
		Capacity: definition.Resources{MilliCPU: 1000, GPUMilli: 10000},
		Free:     definition.Resources{MilliCPU: 1000, GPUMilli: 5000},
		FreePods: 10,
		GPUs:     gpus,
	}
	reqManyGPUs := definition.Request{MilliCPU: 500, GPUMilli: 200, GPUCount: 4}
	reqOneGPU := definition.Request{MilliCPU: 500, GPUMilli: 600, GPUCount: 1}

	s := definition.ClusterState{
		Nodes: []definition.Node{node},
		Pending: []definition.PendingPod{
			{Key: podKey("manyGPUs"), Request: reqManyGPUs},
			{Key: podKey("oneGPU"), Request: reqOneGPU},
		},
		Completed: []definition.CompletedPod{
			// One completion per shape, same duration, so the two candidates differ in p
			// only through their GPU request, not through their estimates.
			completedOf(reqManyGPUs, 10*time.Second),
			completedOf(reqOneGPU, 10*time.Second),
		},
	}

	decisions, err := Scheduler{}.Schedule(context.Background(), s)
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 2 {
		t.Fatalf("got %d decisions, want 2 (500+500 CPU fits, and 4 of the 5 idle GPUs are still idle after oneGPU shares one): %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("oneGPU") {
		t.Errorf("first round placed %v, want oneGPU (manyGPUs' request spans 4 GPUs, so its remaining work outweighs its higher alignment and earlier submission)", got)
	}
}

// TestSchedule_MemoryRequestDimensionDecidesRemainingWorkRanking is the same case for
// p's memory term. Both candidates ask for the same CPU and no GPU, so they share a
// shape (memory is deliberately not part of it) and therefore the same 10s estimate;
// highMemory is submitted first and has the higher alignment, so it can only lose by
// the memory term of its p.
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
	node := definition.Node{
		Name:     "n",
		Capacity: definition.Resources{MilliCPU: 1000, MemoryBytes: 1000},
		Free:     definition.Resources{MilliCPU: 1000, MemoryBytes: 100},
		FreePods: 10,
	}
	reqHighMemory := definition.Request{MilliCPU: 400, MemoryBytes: 100}
	reqNoMemory := definition.Request{MilliCPU: 400}

	s := definition.ClusterState{
		Nodes: []definition.Node{node},
		Pending: []definition.PendingPod{
			{Key: podKey("highMemory"), Request: reqHighMemory},
			{Key: podKey("noMemory"), Request: reqNoMemory},
		},
		Completed: []definition.CompletedPod{
			completedOf(definition.Request{MilliCPU: 400}, 10*time.Second),
		},
	}

	decisions, err := Scheduler{}.Schedule(context.Background(), s)
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 2 {
		t.Fatalf("got %d decisions, want 2 (400+400 CPU and 100+0 memory both fit): %+v", len(decisions), decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("noMemory") {
		t.Errorf("first round placed %v, want noMemory (highMemory's memory request makes its remaining work outweigh its higher alignment and earlier submission)", got)
	}
}

// TestSchedule_LeavesPodPendingWhenNoGPUHasEnoughFreeShareForASharedRequest covers
// chooseGPUIndexes' ok=false path for a request sharing a GPU (units/U06.md's
// "何枚目に置くか", tetris.go's bestIndex == -1 branch): no GPU on the node has enough
// free share for the request, so the Pod must stay pending rather than being placed
// (or the function panicking/returning a nonsensical index).
func TestSchedule_LeavesPodPendingWhenNoGPUHasEnoughFreeShareForASharedRequest(t *testing.T) {
	node := definition.Node{
		Name:     "n",
		Capacity: definition.Resources{MilliCPU: 1000, GPUMilli: 1000},
		Free:     definition.Resources{MilliCPU: 1000, GPUMilli: 200},
		FreePods: 10,
		GPUs:     []definition.GPU{{Index: 0, FreeMilli: 200}}, // less than the 500 requested
	}
	s := definition.ClusterState{
		Nodes: []definition.Node{node},
		Pending: []definition.PendingPod{
			{Key: podKey("shared"), Request: definition.Request{GPUMilli: 500, GPUCount: 1}},
		},
	}

	decisions, err := Scheduler{}.Schedule(context.Background(), s)
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 0 {
		t.Errorf("got %d decisions, want 0 (no GPU has enough free share for the 500-milli request): %+v", len(decisions), decisions)
	}
}

// TestSchedule_LeavesPodPendingWhenTooFewGPUsAreIdleForAWholeGPURequest covers
// chooseGPUIndexes' ok=false path for a multi-GPU request (tetris.go's final
// `return nil, false`): fewer GPUs are fully idle than the request asks for, so the Pod
// must stay pending.
func TestSchedule_LeavesPodPendingWhenTooFewGPUsAreIdleForAWholeGPURequest(t *testing.T) {
	node := definition.Node{
		Name:     "n",
		Capacity: definition.Resources{MilliCPU: 1000, GPUMilli: 2000},
		Free:     definition.Resources{MilliCPU: 1000, GPUMilli: 1500},
		FreePods: 10,
		GPUs: []definition.GPU{
			{Index: 0, FreeMilli: 1000}, // idle
			{Index: 1, FreeMilli: 500},  // not idle
		},
	}
	s := definition.ClusterState{
		Nodes: []definition.Node{node},
		Pending: []definition.PendingPod{
			{Key: podKey("whole"), Request: definition.Request{GPUMilli: 1000, GPUCount: 2}},
		},
	}

	decisions, err := Scheduler{}.Schedule(context.Background(), s)
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 0 {
		t.Errorf("got %d decisions, want 0 (only 1 of the 2 requested GPUs is fully idle): %+v", len(decisions), decisions)
	}
}
