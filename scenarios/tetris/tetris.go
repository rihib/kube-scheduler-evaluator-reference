// Package tetris ports Tetris (Grandl et al., "Multi-Resource Packing for Cluster
// Schedulers", SIGCOMM 2014)'s placement heuristic from the paper's sections 3.2-3.4 to a
// definition.Scheduler. Jobs are one Pod each; Tetris's own fairness knob is held at 0
// (every pending Pod is a candidate) and its DAG-barrier knob is unused, and it never
// preempts a running Pod.
package tetris

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

const (
	// gpuCapacityMilli is the capacity of one device ("gpu-<index>" key), in the unit of
	// the shares a request lists.
	gpuCapacityMilli = 1000
	// gpuKind is the Kind of the adapter that reads the devices of a node and the shares
	// a Pod asks for, and gpuKeyPrefix is how the keys of its devices start.
	gpuKind      = "gpu"
	gpuKeyPrefix = "gpu-"
)

// Scheduler places Pods with Tetris's heuristic. It holds no state of its own: every
// value Schedule needs (which requests have completed, and how long they ran) comes
// from the definition.ClusterState handed to each call (its Completed field), so a
// fresh Scheduler is equivalent to a reused one.
type Scheduler struct{}

// New creates a Scheduler. It matches the func() (definition.Scheduler, error) shape of
// definition.CustomSchedulerSpec.New.
func New() (definition.Scheduler, error) { return Scheduler{}, nil }

// Schedule implements Tetris's placement rule: nodes are visited in the order s.Nodes
// already carries them (name order); for each node, the pending Pod with the highest
// a − ε·p among those that still fit is placed, repeatedly, until none do, before moving
// to the next node. Ties keep the earliest-submitted candidate (s.Pending's own order).
// Whether a Pod fits is decided by definition.Apply, the function the evaluator
// validates the decisions with.
func (Scheduler) Schedule(_ context.Context, s definition.ClusterState) ([]definition.Decision, error) {
	estimate, err := buildDurationEstimator(s.Completed)
	if err != nil {
		return nil, fmt.Errorf("tetris.Scheduler.Schedule: %w", err)
	}
	requests := make(map[definition.PodKey]request, len(s.Pending))
	for _, pp := range s.Pending {
		req, err := requestOf(pp.Request, pp.Details)
		if err != nil {
			return nil, fmt.Errorf("tetris.Scheduler.Schedule: pod %v: %w", pp.Key, err)
		}
		requests[pp.Key] = req
	}
	placed := make(map[definition.PodKey]bool, len(s.Pending))

	var decisions []definition.Decision
	for _, n := range s.Nodes {
		node := n
		for {
			winner, ok, err := bestCandidate(s.Pending, requests, s.Adapters, placed, node, estimate)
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

// request is what a pending or completed Pod asks for, as Tetris reads it: the
// resources Kubernetes knows (CPU and memory) and the devices. It is comparable.
type request struct {
	milliCPU    int64
	memoryBytes int64
	gpuMilli    int64 // the share of one device each of the gpuCount devices is asked for
	gpuCount    int
}

// requestOf reads the request of a Pod from its resources and its details. A Pod with
// no "gpu" detail asks for no device. The detail is the list of shares, one for each
// device asked for, all the same.
func requestOf(resources definition.Resources, details map[string]definition.RequestDetail) (request, error) {
	r := request{milliCPU: resources.Get("cpu"), memoryBytes: resources.Get("memory")}
	detail, asks := details[gpuKind]
	if !asks {
		return r, nil
	}
	var shares []string
	if err := detail.Decode(&shares); err != nil {
		return request{}, fmt.Errorf("the %q request detail is not a list of shares: %w", gpuKind, err)
	}
	for _, share := range shares {
		milli, err := strconv.ParseInt(share, 10, 64)
		if err != nil {
			return request{}, fmt.Errorf("the share %q of the %q request detail is not a number: %w", share, gpuKind, err)
		}
		if r.gpuCount > 0 && milli != r.gpuMilli {
			return request{}, fmt.Errorf("the shares %v of the %q request detail differ, which Tetris does not support", shares, gpuKind)
		}
		r.gpuMilli = milli
		r.gpuCount++
	}
	return r, nil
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
func bestCandidate(pending []definition.PendingPod, requests map[definition.PodKey]request, adapters []definition.Adapter, placed map[definition.PodKey]bool, node definition.Node, estimate func(request) time.Duration) (candidate, bool, error) {
	var candidates []candidate
	for _, pp := range pending {
		if placed[pp.Key] {
			continue
		}
		req := requests[pp.Key]
		allocation, ok, err := chooseDevices(node, req)
		if err != nil {
			return candidate{}, false, fmt.Errorf("tetris.bestCandidate: pod %v: %w", pp.Key, err)
		}
		if !ok {
			continue
		}
		after, err := definition.Apply(
			definition.ClusterState{Nodes: []definition.Node{node}, Pending: []definition.PendingPod{pp}, Adapters: adapters},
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
			a:          alignment(req, node),
			p:          remainingWork(req, node, estimate(req)),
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

// ratio is x normalized by capacity, 0 if capacity is 0 (a node with no device, say), so
// alignment and remainingWork never divide by zero.
func ratio(x, capacity int64) float64 {
	if capacity == 0 {
		return 0
	}
	return float64(x) / float64(capacity)
}

// totalGPUMilli is req's total requested share across every device it asks for.
func totalGPUMilli(req request) int64 {
	return req.gpuMilli * int64(req.gpuCount)
}

// gpuMilliOf sums the quantities of the device keys in r.
func gpuMilliOf(r definition.Resources) int64 {
	var total int64
	for _, name := range r.Names() {
		if strings.HasPrefix(name, gpuKeyPrefix) {
			total += r.Get(name)
		}
	}
	return total
}

// alignment is Tetris's "a": the dot product of req's resource-request vector and
// node's free-resource vector, each normalized by node's own capacity, with every
// resource (CPU, memory, devices) weighted equally.
func alignment(req request, node definition.Node) float64 {
	cpu := ratio(req.milliCPU, node.Capacity.Get("cpu")) * ratio(node.Free.Get("cpu"), node.Capacity.Get("cpu"))
	mem := ratio(req.memoryBytes, node.Capacity.Get("memory")) * ratio(node.Free.Get("memory"), node.Capacity.Get("memory"))
	gpuCapacity := gpuMilliOf(node.Capacity)
	gpu := ratio(totalGPUMilli(req), gpuCapacity) * ratio(gpuMilliOf(node.Free), gpuCapacity)
	return cpu + mem + gpu
}

// remainingWork is Tetris's "p": req's resource-request vector, normalized by node's
// capacity and summed across resources, times the estimated execution duration.
func remainingWork(req request, node definition.Node, duration time.Duration) float64 {
	cpu := ratio(req.milliCPU, node.Capacity.Get("cpu"))
	mem := ratio(req.memoryBytes, node.Capacity.Get("memory"))
	gpu := ratio(totalGPUMilli(req), gpuMilliOf(node.Capacity))
	return (cpu + mem + gpu) * duration.Seconds()
}

// requestShape is the part of a request that completions are grouped by when estimating
// remaining execution time: Pods with the same CPU, the same device share and the same
// number of devices. Memory is deliberately excluded: two requests that differ only in
// memory are the same shape for this purpose.
type requestShape struct {
	milliCPU int64
	gpuMilli int64
	gpuCount int
}

func shapeOf(req request) requestShape {
	return requestShape{milliCPU: req.milliCPU, gpuMilli: req.gpuMilli, gpuCount: req.gpuCount}
}

// buildDurationEstimator groups completed's durations by requestShape, and returns a
// function that estimates a request's remaining execution time: the median duration of
// completed Pods sharing its shape, falling back to the median of every completed Pod's
// duration when none shares it, and to 0 when nothing has completed at all.
func buildDurationEstimator(completed []definition.CompletedPod) (func(request) time.Duration, error) {
	bySameShape := map[requestShape][]time.Duration{}
	var all []time.Duration
	for _, c := range completed {
		req, err := requestOf(c.Request, c.Details)
		if err != nil {
			return nil, fmt.Errorf("a completed pod: %w", err)
		}
		d := c.FinishedAt.Sub(c.StartedAt)
		bySameShape[shapeOf(req)] = append(bySameShape[shapeOf(req)], d)
		all = append(all, d)
	}
	allMedian := median(all)
	return func(req request) time.Duration {
		if durations, ok := bySameShape[shapeOf(req)]; ok {
			return median(durations)
		}
		return allMedian
	}, nil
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

// chooseDevices picks which of node's devices req would be placed on, as the allocation
// of their keys. A request for a share of one device (a count of 1 and a share below a
// whole device) takes the device with the smallest sufficient free share (best-fit),
// ties keeping the lowest index; this is the paper's baseline. A scheduler for which the
// choice of device is part of its own judgment (one that scores candidates by
// fragmentation, say) chooses for itself instead. Any other request (more than one
// device, or a whole one) takes the lowest-indexed fully idle devices, as many as it asks
// for. ok is false if node cannot supply what req asks for.
func chooseDevices(node definition.Node, req request) (definition.Resources, bool, error) {
	if req.gpuCount == 0 {
		return definition.Resources{}, true, nil
	}
	devices, err := freeDevices(node)
	if err != nil {
		return definition.Resources{}, false, err
	}
	if req.gpuCount == 1 && req.gpuMilli < gpuCapacityMilli {
		best := -1
		for i, d := range devices {
			if d.free < req.gpuMilli {
				continue
			}
			if best == -1 || d.free < devices[best].free {
				best = i
			}
		}
		if best == -1 {
			return definition.Resources{}, false, nil
		}
		return definition.NewResources(map[string]int64{devices[best].key: req.gpuMilli}), true, nil
	}
	chosen := make(map[string]int64, req.gpuCount)
	for _, d := range devices {
		if d.free == gpuCapacityMilli {
			chosen[d.key] = req.gpuMilli
			if len(chosen) == req.gpuCount {
				return definition.NewResources(chosen), true, nil
			}
		}
	}
	return definition.Resources{}, false, nil
}

// device is one device of a node and its free share.
type device struct {
	key   string
	index int
	free  int64
}

// deviceKey is the key of the device at index; parseDeviceKey reads the index back, and
// ok is false for a name that is not a device key.
func deviceKey(index int) string { return gpuKeyPrefix + strconv.Itoa(index) }

func parseDeviceKey(name string) (index int, ok bool) {
	rest, found := strings.CutPrefix(name, gpuKeyPrefix)
	if !found {
		return 0, false
	}
	index, err := strconv.Atoi(rest)
	if err != nil || deviceKey(index) != name {
		return 0, false
	}
	return index, true
}

// freeDevices lists the devices of node that have any free share, in index order. A
// device with no free share is not in node.Free at all. A key that starts like a device
// key but does not read as one is an error: skipping it would hide that device's free
// share and leave Pods pending without saying why.
func freeDevices(node definition.Node) ([]device, error) {
	var devices []device
	for _, name := range node.Free.Names() {
		if !strings.HasPrefix(name, gpuKeyPrefix) {
			continue
		}
		index, ok := parseDeviceKey(name)
		if !ok {
			return nil, fmt.Errorf("node %q has the key %q, which does not read as a device key (%s<index>)", node.Name, name, gpuKeyPrefix)
		}
		devices = append(devices, device{key: name, index: index, free: node.Free.Get(name)})
	}
	sort.Slice(devices, func(i, j int) bool { return devices[i].index < devices[j].index })
	return devices, nil
}
