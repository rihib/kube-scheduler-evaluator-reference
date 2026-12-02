// Package tetris ports Tetris (Grandl et al., "Multi-Resource Packing for Cluster
// Schedulers", SIGCOMM 2014)'s placement heuristic from the paper's sections 3.2-3.4 to a
// definition.Scheduler. Jobs are one Pod each; Tetris's own fairness knob is held at 0
// (every pending Pod is a candidate) and its DAG-barrier knob is unused, and it never
// preempts a running Pod.
//
// Tetris knows nothing of how a node's devices or a Pod's request for them are written.
// It weighs the resources Kubernetes counts (CPU, memory) and, for each adapter, the
// total of that adapter's keys; which keys a Pod takes is for the adapter to choose.
package tetris

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

// Scheduler places Pods with Tetris's heuristic. It holds no state of its own beyond the
// adapters it chooses devices with: every value Schedule needs (which requests have
// completed, and how long they ran) comes from the definition.ClusterState handed to
// each call (its Completed field), so a fresh Scheduler is equivalent to a reused one.
type Scheduler struct {
	adapters []adapter.Adapter
}

// New returns what creates a Scheduler that chooses the devices of a Pod with adapters.
// It matches the func() (definition.Scheduler, error) shape of
// definition.CustomSchedulerSpec.New.
func New(adapters ...adapter.Adapter) func() (definition.Scheduler, error) {
	return func() (definition.Scheduler, error) { return Scheduler{adapters: adapters}, nil }
}

// Schedule implements Tetris's placement rule: nodes are visited in the order s.Nodes
// already carries them (name order); for each node, the pending Pod with the highest
// a − ε·p among those that still fit is placed, repeatedly, until none do, before moving
// to the next node. Ties keep the earliest-submitted candidate (s.Pending's own order).
// Whether a Pod fits is decided by definition.Apply, the function the evaluator
// validates the decisions with.
func (sch Scheduler) Schedule(_ context.Context, s definition.ClusterState) ([]definition.Decision, error) {
	estimate := buildDurationEstimator(s.Completed)
	placed := make(map[definition.PodKey]bool, len(s.Pending))

	var decisions []definition.Decision
	for _, n := range s.Nodes {
		node := n
		for {
			winner, ok, err := sch.bestCandidate(s, placed, node, estimate)
			if err != nil {
				return nil, fmt.Errorf("tetris.Scheduler.Schedule: %w", err)
			}
			if !ok {
				break
			}
			node = winner.placedNode
			placed[winner.pod.Key] = true
			decisions = append(decisions, definition.Bind{Pod: winner.pod.Key, Node: n.Name, Allocation: winner.allocation})
		}
	}
	return decisions, nil
}

// candidate is one pending Pod Tetris could place on the node bestCandidate is
// considering: its Tetris alignment score (a), estimated remaining work (p), which
// devices it would take, and the node as it would be afterwards.
type candidate struct {
	pod        definition.PendingPod
	allocation definition.Resources
	placedNode definition.Node
	a, p       float64
}

// bestCandidate returns the pending Pod (not already in placed) with the highest
// a − ε·p on node, where ε is the mean of the candidates' own a divided by the mean of
// their own p (ε·p is forced to 0 when the mean p is 0). ok is false if nothing pending
// fits node at all.
func (sch Scheduler) bestCandidate(s definition.ClusterState, placed map[definition.PodKey]bool, node definition.Node, estimate func(definition.PendingPod) time.Duration) (candidate, bool, error) {
	var candidates []candidate
	for _, pp := range s.Pending {
		if placed[pp.Key] {
			continue
		}
		allocation, ok, err := sch.chooseDevices(node, pp)
		if err != nil {
			return candidate{}, false, fmt.Errorf("tetris.bestCandidate: pod %v: %w", pp.Key, err)
		}
		if !ok {
			continue
		}
		after, err := definition.Apply(
			definition.ClusterState{Nodes: []definition.Node{node}, Pending: []definition.PendingPod{pp}, Adapters: s.Adapters},
			definition.Bind{Pod: pp.Key, Node: node.Name, Allocation: allocation},
		)
		if err != nil {
			// definition.ErrDoesNotFit means this Pod simply does not fit node right now
			// (or its placement constraints do not match the node): skip it and let a
			// later round (once something else frees room) or a later node try again.
			// Any other error means chooseDevices returned something Apply calls
			// inconsistent, which is this package's own bug, not a Pod that merely does
			// not fit; swallowing it would silently leave a placeable Pod pending
			// forever instead of failing the run.
			if errors.Is(err, definition.ErrDoesNotFit) {
				continue
			}
			return candidate{}, false, fmt.Errorf("tetris.bestCandidate: pod %v: %w", pp.Key, err)
		}
		candidates = append(candidates, candidate{
			pod:        pp,
			allocation: allocation,
			placedNode: after.Nodes[0],
			a:          alignment(pp.Request, allocation, node),
			p:          remainingWork(pp.Request, allocation, node, estimate(pp)),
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

// chooseDevices asks the adapter of each request detail of pp which of node's keys the
// Pod would take, and returns the allocation of all of them. ok is false if node cannot
// supply what some detail asks for. A Pod with no request detail takes no key.
func (sch Scheduler) chooseDevices(node definition.Node, pp definition.PendingPod) (definition.Resources, bool, error) {
	var allocation definition.Resources
	for _, kind := range sortedKinds(pp.Details) {
		a, ok := sch.adapterOf(kind)
		if !ok {
			return definition.Resources{}, false, fmt.Errorf("the request asks for %q, which none of Tetris's adapters is for", kind)
		}
		chosen, ok, err := a.Choose(node.Free, pp.Details[kind])
		if err != nil || !ok {
			return definition.Resources{}, false, err
		}
		allocation = allocation.Add(chosen)
	}
	return allocation, true, nil
}

func (sch Scheduler) adapterOf(kind string) (adapter.Adapter, bool) {
	for _, a := range sch.adapters {
		if a.Kind() == kind {
			return a, true
		}
	}
	return nil, false
}

// ratio is x normalized by capacity, 0 if capacity is 0 (a node with no device, say), so
// alignment and remainingWork never divide by zero.
func ratio(x, capacity int64) float64 {
	if capacity == 0 {
		return 0
	}
	return float64(x) / float64(capacity)
}

// totalsByKind sums r over the keys of each adapter kind the node has, given by
// node.KeyKinds. A name that is not a key of the node is left out.
func totalsByKind(r definition.Resources, node definition.Node) map[string]int64 {
	totals := make(map[string]int64, len(node.KeyKinds))
	for _, name := range r.Names() {
		if kind, ok := node.KeyKinds[name]; ok {
			totals[kind] += r.Get(name)
		}
	}
	return totals
}

// kubernetesResourcesOf lists the resources of node's capacity that Kubernetes counts
// (CPU, memory, and any other), that is, all but the keys of adapters, in name order.
func kubernetesResourcesOf(node definition.Node) []string {
	var names []string
	for _, name := range node.Capacity.Names() {
		if _, isKey := node.KeyKinds[name]; !isKey {
			names = append(names, name)
		}
	}
	return names
}

// kindsOf lists the adapter kinds node has keys of, in order.
func kindsOf(node definition.Node) []string {
	seen := make(map[string]bool, len(node.KeyKinds))
	var kinds []string
	for _, kind := range node.KeyKinds {
		if !seen[kind] {
			seen[kind] = true
			kinds = append(kinds, kind)
		}
	}
	sort.Strings(kinds)
	return kinds
}

// alignment is Tetris's "a": the dot product of the request's resource vector and
// node's free-resource vector, each normalized by node's own capacity, with every
// resource weighted equally: each resource Kubernetes counts, and the total of each
// adapter's keys (the request's part of which is what allocation takes).
func alignment(request, allocation definition.Resources, node definition.Node) float64 {
	var a float64
	for _, name := range kubernetesResourcesOf(node) {
		a += ratio(request.Get(name), node.Capacity.Get(name)) * ratio(node.Free.Get(name), node.Capacity.Get(name))
	}
	asked, capacity, free := totalsByKind(allocation, node), totalsByKind(node.Capacity, node), totalsByKind(node.Free, node)
	for _, kind := range kindsOf(node) {
		a += ratio(asked[kind], capacity[kind]) * ratio(free[kind], capacity[kind])
	}
	return a
}

// remainingWork is Tetris's "p": the request's resource vector, normalized by node's
// capacity and summed across resources, times the estimated execution duration.
func remainingWork(request, allocation definition.Resources, node definition.Node, duration time.Duration) float64 {
	var sum float64
	for _, name := range kubernetesResourcesOf(node) {
		sum += ratio(request.Get(name), node.Capacity.Get(name))
	}
	asked, capacity := totalsByKind(allocation, node), totalsByKind(node.Capacity, node)
	for _, kind := range kindsOf(node) {
		sum += ratio(asked[kind], capacity[kind])
	}
	return sum * duration.Seconds()
}

// requestShape is the part of a request that completions are grouped by when estimating
// remaining execution time: Pods with the same CPU and the same request details (one text
// per adapter kind, in kind order). Memory is deliberately excluded: two requests that
// differ only in memory are the same shape for this purpose.
type requestShape struct {
	milliCPU int64
	details  string
}

func shapeOf(resources definition.Resources, details map[string]definition.RequestDetail) requestShape {
	var b strings.Builder
	for _, kind := range sortedKinds(details) {
		fmt.Fprintf(&b, "%s=%s;", kind, details[kind].JSON())
	}
	return requestShape{milliCPU: resources.Get("cpu"), details: b.String()}
}

func sortedKinds(details map[string]definition.RequestDetail) []string {
	kinds := make([]string, 0, len(details))
	for kind := range details {
		kinds = append(kinds, kind)
	}
	sort.Strings(kinds)
	return kinds
}

// buildDurationEstimator groups completed's durations by requestShape, and returns a
// function that estimates a pending Pod's remaining execution time: the median duration
// of completed Pods sharing its shape, falling back to the median of every completed
// Pod's duration when none shares it, and to 0 when nothing has completed at all.
func buildDurationEstimator(completed []definition.CompletedPod) func(definition.PendingPod) time.Duration {
	bySameShape := map[requestShape][]time.Duration{}
	var all []time.Duration
	for _, c := range completed {
		shape := shapeOf(c.Request, c.Details)
		d := c.FinishedAt.Sub(c.StartedAt)
		bySameShape[shape] = append(bySameShape[shape], d)
		all = append(all, d)
	}
	allMedian := median(all)
	return func(pp definition.PendingPod) time.Duration {
		if durations, ok := bySameShape[shapeOf(pp.Request, pp.Details)]; ok {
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
