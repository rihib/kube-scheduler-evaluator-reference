// Package tetris ports Tetris (Grandl et al., "Multi-Resource Packing for Cluster
// Schedulers", SIGCOMM 2014)'s placement heuristic from the paper's sections 3.2-3.4
// (units/U06.md "Tetris の再実装") to a definition.Scheduler (units/U04.md's new
// scheduling port). Jobs are one Pod each; Tetris's own fairness knob is held at 0 (every
// pending Pod is a candidate) and its DAG-barrier knob is unused (decisions.md's Out of
// Scope), and it never preempts a running Pod.
package tetris

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

// gpuCapacityMilli is the capacity of one GPU, in the same unit as
// definition.Request.GPUMilli and definition.GPU.FreeMilli (decisions.md "1 枚の容量は
// 1000 milli とする").
const gpuCapacityMilli = 1000

// Scheduler places Pods with Tetris's heuristic. It holds no state of its own: every
// value Schedule needs (which requests have completed, and how long they ran) comes
// from the definition.ClusterState handed to each call (its Completed field), so a
// fresh Scheduler is equivalent to a reused one.
type Scheduler struct{}

// New creates a Scheduler. It matches the func() (definition.Scheduler, error) shape
// cmd/evaluator.WithCustomSchedulerScenario expects for newScheduler.
func New() (definition.Scheduler, error) { return Scheduler{}, nil }

// Schedule implements Tetris's placement rule (units/U06.md Implementation Decisions
// "配置の決め方"): nodes are visited in the order s.Nodes already carries them
// (definition.ClusterState's doc comment: "in name order"); for each node, the pending
// Pod with the highest a − ε·p among those that still fit is placed, repeatedly, until
// none do, before moving to the next node. Ties keep the earliest-submitted candidate
// (s.Pending's own order).
func (Scheduler) Schedule(_ context.Context, s definition.ClusterState) ([]definition.Decision, error) {
	estimate := buildDurationEstimator(s.Completed)
	placed := make(map[definition.PodKey]bool, len(s.Pending))

	var decisions []definition.Decision
	for _, n := range s.Nodes {
		node := n
		for {
			winner, ok, err := bestCandidate(s.Pending, placed, node, estimate)
			if err != nil {
				return nil, fmt.Errorf("tetris.Scheduler.Schedule: %w", err)
			}
			if !ok {
				break
			}
			placedNode, err := node.Place(winner.pod.Request, winner.gpuIndexes)
			if err != nil {
				// bestCandidate only returns candidates node.Place already accepted
				// against this same node value, so disagreeing here is this package's
				// own bug, not bad input.
				return nil, fmt.Errorf("tetris.Scheduler.Schedule: candidate %v no longer fits node %q: %w", winner.pod.Key, n.Name, err)
			}
			node = placedNode
			placed[winner.pod.Key] = true
			decisions = append(decisions, definition.Bind{Pod: winner.pod.Key, Node: n.Name, GPUIndexes: winner.gpuIndexes})
		}
	}
	return decisions, nil
}

// candidate is one pending Pod Tetris could place on the node bestCandidate is
// considering: its Tetris alignment score (a), estimated remaining work (p), and which
// GPUs it would take (units/U06.md's "何枚目に置くか").
type candidate struct {
	pod        definition.PendingPod
	gpuIndexes []int
	a, p       float64
}

// bestCandidate returns the pending Pod (not already in placed) with the highest
// a − ε·p on node, where ε is the mean of the candidates' own a divided by the mean of
// their own p (units/U06.md "ε = ā/p̄: その時点の候補の a と p の平均の比"; ε·p is
// forced to 0 when the mean p is 0, per the same Implementation Decisions). ok is false
// if nothing pending fits node at all.
func bestCandidate(pending []definition.PendingPod, placed map[definition.PodKey]bool, node definition.Node, estimate func(definition.Request) time.Duration) (candidate, bool, error) {
	var candidates []candidate
	for _, pp := range pending {
		if placed[pp.Key] {
			continue
		}
		gpuIndexes, ok := chooseGPUIndexes(node, pp.Request)
		if !ok {
			continue
		}
		if _, err := node.Place(pp.Request, gpuIndexes); err != nil {
			// definition.ErrDoesNotFit means this Pod simply does not fit node right
			// now, same as chooseGPUIndexes returning ok=false above: skip it and let
			// a later round (once something else frees room) or a later node try
			// again. Any other error (definition.ErrInvalidGPUIndexes) means
			// chooseGPUIndexes returned something inconsistent with req, which is
			// this package's own bug, not a Pod that merely does not fit; swallowing
			// it here would silently leave a placeable Pod pending forever instead of
			// failing the run.
			if errors.Is(err, definition.ErrDoesNotFit) {
				continue
			}
			return candidate{}, false, fmt.Errorf("tetris.bestCandidate: pod %v: %w", pp.Key, err)
		}
		candidates = append(candidates, candidate{
			pod:        pp,
			gpuIndexes: gpuIndexes,
			a:          alignment(pp.Request, node),
			p:          remainingWork(pp.Request, node, estimate(pp.Request)),
		})
	}
	if len(candidates) == 0 {
		return candidate{}, false, nil
	}

	var sumA, sumP float64
	for _, c := range candidates {
		sumA += c.a
		sumP += c.p
	}
	count := float64(len(candidates))
	meanA, meanP := sumA/count, sumP/count
	var eps float64
	if meanP != 0 {
		eps = meanA / meanP
	}

	best := candidates[0]
	bestScore := best.a - eps*best.p
	for _, c := range candidates[1:] {
		if score := c.a - eps*c.p; score > bestScore {
			best, bestScore = c, score
		}
	}
	return best, true, nil
}

// ratio is x normalized by capacity, 0 if capacity is 0 (a node with no GPU, say), so
// alignment and remainingWork never divide by zero.
func ratio(x, capacity int64) float64 {
	if capacity == 0 {
		return 0
	}
	return float64(x) / float64(capacity)
}

// totalGPUMilli is req's total requested GPU share across every GPU it asks for.
func totalGPUMilli(req definition.Request) int64 {
	return req.GPUMilli * int64(req.GPUCount)
}

// alignment is Tetris's "a": the dot product of req's resource-request vector and
// node's free-resource vector, each normalized by node's own capacity, with every
// resource (CPU, memory, GPU) weighted equally (units/U06.md Implementation Decisions
// "a（alignment）").
func alignment(req definition.Request, node definition.Node) float64 {
	cpu := ratio(req.MilliCPU, node.Capacity.MilliCPU) * ratio(node.Free.MilliCPU, node.Capacity.MilliCPU)
	mem := ratio(req.MemoryBytes, node.Capacity.MemoryBytes) * ratio(node.Free.MemoryBytes, node.Capacity.MemoryBytes)
	gpu := ratio(totalGPUMilli(req), node.Capacity.GPUMilli) * ratio(node.Free.GPUMilli, node.Capacity.GPUMilli)
	return cpu + mem + gpu
}

// remainingWork is Tetris's "p": req's resource-request vector, normalized by node's
// capacity and summed across resources, times the estimated execution duration
// (units/U06.md Implementation Decisions "p（残りの仕事量）").
func remainingWork(req definition.Request, node definition.Node, duration time.Duration) float64 {
	cpu := ratio(req.MilliCPU, node.Capacity.MilliCPU)
	mem := ratio(req.MemoryBytes, node.Capacity.MemoryBytes)
	gpu := ratio(totalGPUMilli(req), node.Capacity.GPUMilli)
	return (cpu + mem + gpu) * duration.Seconds()
}

// requestShape is the part of a definition.Request that spec.md's 決まり 4 groups
// completions by when estimating remaining execution time: "要求の形（CPU、GPU の
// 割合、GPU の枚数）が同じ Pod". MemoryBytes is deliberately excluded — two requests
// that differ only in memory are the same shape for this purpose, even though
// definition.Request itself (and so == on the whole struct) would tell them apart.
type requestShape struct {
	MilliCPU int64
	GPUMilli int64
	GPUCount int
}

func shapeOf(req definition.Request) requestShape {
	return requestShape{MilliCPU: req.MilliCPU, GPUMilli: req.GPUMilli, GPUCount: req.GPUCount}
}

// buildDurationEstimator groups completed's durations by requestShape, and returns a
// function that estimates a request's remaining execution time: the median duration of
// completed Pods sharing its shape, falling back to the median of every completed Pod's
// duration when none shares it, and to 0 when nothing has completed at all (units/
// U06.md Implementation Decisions "実行時間の見積もり").
func buildDurationEstimator(completed []definition.CompletedPod) func(definition.Request) time.Duration {
	bySameShape := map[requestShape][]time.Duration{}
	var all []time.Duration
	for _, c := range completed {
		d := c.FinishedAt.Sub(c.StartedAt)
		bySameShape[shapeOf(c.Request)] = append(bySameShape[shapeOf(c.Request)], d)
		all = append(all, d)
	}
	allMedian := median(all)
	return func(req definition.Request) time.Duration {
		if durations, ok := bySameShape[shapeOf(req)]; ok {
			return median(durations)
		}
		return allMedian
	}
}

// median returns the median of durations (0 if it is empty), averaging the two middle
// values when there is an even count.
func median(durations []time.Duration) time.Duration {
	if len(durations) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), durations...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	mid := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[mid]
	}
	return (sorted[mid-1] + sorted[mid]) / 2
}

// chooseGPUIndexes picks which of node's GPUs req would be placed at (units/U06.md's
// "何枚目に置くか"). Which of the two branches below applies is decided by the same
// two-shape split FGD's GPU-sharing Filter/Reserve use (the gpuCapacityMilli
// threshold), but the shared branch's own pick is not FGD's: scenarios/fgd's
// ScoreAndGPUIndexes scores candidates by fragmentation against a Distribution, while
// this follows spec.md's 決まり 5 ("FGD の論文の基準手法" — the paper's baseline, a
// different thing from FGD's own implementation): best-fit, the GPU with the smallest
// sufficient free share, ties keeping the lowest index tried first. Any other request
// (GPUCount > 1, or GPUMilli == gpuCapacityMilli) takes the GPUCount lowest-indexed
// fully idle GPUs — the one part the two shapes agree on. ok is false if node cannot
// supply what req asks for.
func chooseGPUIndexes(node definition.Node, req definition.Request) (indexes []int, ok bool) {
	if req.GPUCount == 0 {
		return nil, true
	}
	if req.GPUCount == 1 && req.GPUMilli < gpuCapacityMilli {
		bestIndex, bestFree := -1, int64(-1)
		for _, g := range node.GPUs {
			if g.FreeMilli < req.GPUMilli {
				continue
			}
			if bestIndex == -1 || g.FreeMilli < bestFree {
				bestIndex, bestFree = g.Index, g.FreeMilli
			}
		}
		if bestIndex == -1 {
			return nil, false
		}
		return []int{bestIndex}, true
	}
	idle := make([]int, 0, req.GPUCount)
	for _, g := range node.GPUs {
		if g.FreeMilli == gpuCapacityMilli {
			idle = append(idle, g.Index)
			if len(idle) == req.GPUCount {
				return idle, true
			}
		}
	}
	return nil, false
}
