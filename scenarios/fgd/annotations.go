package fgd

import (
	"fmt"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/kubernetes/pkg/scheduler/framework"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

// MilliAnnotationKey, CountAnnotationKey and IndexAnnotationKey name a Pod's GPU
// request and placement (decisions.md "GPU の annotation の形"): the same keys
// evaluator's internal/cluster/pod package uses for the Pod side (that package is
// internal to the evaluator module and so cannot be imported from here; the string
// values are the contract, shared by construction with scenarios/clusterdata's
// identical constants). A Node's GPU count is not one of these Pod annotations: it is
// a capacity/allocatable scalar resource under CountAnnotationKey's own name
// (scenarios/clusterdata's buildInputVersionNode; pendingGPUAllocations.nodeState
// below reads it off nodeInfo.Allocatable, not off the Node's annotations).
const (
	MilliAnnotationKey = "alibabacloud.com/gpu-milli"
	CountAnnotationKey = "alibabacloud.com/gpu-count"
	IndexAnnotationKey = "alibabacloud.com/gpu-index"
	// ModelAnnotationKey names the GPU model a Pod is constrained to, the key FGD's
	// public implementation reads for Request.GPUType.
	ModelAnnotationKey = "alibabacloud.com/gpu-card-model"
)

// RequestFromAnnotations reads a resource request the way FGD's fragmentation and
// score calculations see it (Request), out of a Pod's (or a ReplicaSet template's)
// own containers and annotations: CPU summed over every container's Requests, and, if
// annotations carries MilliAnnotationKey, how much of a GPU is wanted and how many
// (decisions.md "GPU の annotation の形"). It is exported so that both requestFromPod
// (a bound/scheduled Pod) and RequestsFromEvents (a ReplicaSet template, before any
// Pod exists) build a Request the same way, instead of each reimplementing
// this parsing — two copies would silently drift the moment the annotation contract
// changes in only one of them.
//
// MilliGPU, when present, must be between 1 and gpuCapacityMilli (Request's own
// documented invariant): a value outside that range is rejected here, at the one
// place every Request is built, rather than being carried silently into fragmentation
// and score calculations that assume it always holds.
//
// GPUType is always "" (decisions.md's Out of Scope lists GPU model constraints as
// out of scope: the dataset this experiment runs has no constrained Pod, so this port
// does not reconstruct a GPU-model constraint from node affinity — the default
// NodeAffinity Filter plugin, which stays enabled via Plugins' MultiPoint list,
// already keeps a constrained Pod off a node of the wrong model before Filter or
// Score ever sees it).
func RequestFromAnnotations(containers []v1.Container, annotations map[string]string) (Request, error) {
	var milliCPU int64
	for _, c := range containers {
		milliCPU += c.Resources.Requests.Cpu().MilliValue()
	}

	milliRaw, hasMilli := annotations[MilliAnnotationKey]
	if !hasMilli {
		return Request{MilliCPU: milliCPU}, nil
	}
	milli, err := strconv.ParseInt(milliRaw, 10, 64)
	if err != nil {
		return Request{}, fmt.Errorf("fgd.RequestFromAnnotations: invalid %s annotation %q: %w", MilliAnnotationKey, milliRaw, err)
	}
	if milli < 1 || milli > gpuCapacityMilli {
		return Request{}, fmt.Errorf("fgd.RequestFromAnnotations: %s %q must be between 1 and %d", MilliAnnotationKey, milliRaw, gpuCapacityMilli)
	}
	count := 1
	if countRaw, ok := annotations[CountAnnotationKey]; ok {
		count, err = strconv.Atoi(countRaw)
		if err != nil {
			return Request{}, fmt.Errorf("fgd.RequestFromAnnotations: invalid %s annotation %q: %w", CountAnnotationKey, countRaw, err)
		}
	}
	return Request{MilliCPU: milliCPU, MilliGPU: milli, GPUCount: count}, nil
}

// RequestsFromEvents reads every Pod an input version submits as an fgd.Request, in
// submission order, out of the Create events whose Object is a Pod's ReplicaSet
// (scenarios/clusterdata's buildInputVersionJob: one ReplicaSet per Pod, replicas 1).
// Node events (the input version's other kind) carry no such Request and are skipped.
//
// Exported here, instead of living once in experiments/fgd-tetris and once in cmd/fragrate, because
// both commands build the same FGD distribution (experiments/fgd-tetris, to run FGD's own plugin;
// cmd/fragrate, to replay the same fragmentation calculation from a recorded run) from
// the same input version the same way (round1 review, maintainability Must: the two
// copies had drifted into looking identical, a Shotgun Surgery risk the moment either
// one's reading of RequestFromAnnotations or the ReplicaSet shape changes). Both already
// depend on this package, so this is not a new dependency for either.
func RequestsFromEvents(events []definition.Event) ([]Request, error) {
	var requests []Request
	for _, e := range events {
		rs, ok := e.Object().(*appsv1.ReplicaSet)
		if !ok {
			continue
		}
		req, err := RequestFromAnnotations(rs.Spec.Template.Spec.Containers, rs.Spec.Template.Annotations)
		if err != nil {
			return nil, fmt.Errorf("fgd.RequestsFromEvents: pod %s: %w", rs.Name, err)
		}
		requests = append(requests, req)
	}
	return requests, nil
}

// requestFromPod is RequestFromAnnotations for a bound/scheduled Pod, with the Pod's
// own namespace/name added to any error for context.
func requestFromPod(pod *v1.Pod) (Request, error) {
	req, err := RequestFromAnnotations(pod.Spec.Containers, pod.Annotations)
	if err != nil {
		return Request{}, fmt.Errorf("pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}
	return req, nil
}

// nodeState builds the NodeState FGD's pure functions need out of nodeInfo: free CPU
// from kube-scheduler's own Allocatable/Requested accounting (the same figures the
// default NodeResourcesFit Filter uses, so this port's view of "free" never disagrees
// with the Filter that actually enforces it), and, if the node's
// Allocatable carries a CountAnnotationKey scalar resource (scenarios/clusterdata's
// buildInputVersionNode sets it as a node capacity/allocatable entry, not an
// annotation, precisely so this port can read it straight off nodeInfo.Allocatable
// without any translation), the free share of each of its GPUs, computed from scratch
// each call by subtracting every bound Pod's allocation from gpuCapacityMilli. A node
// with no such scalar resource (not a GPU node) gets a nil GPUFreeMilli.
//
// Each bound Pod's allocation is read back from its own IndexAnnotationKey/
// MilliAnnotationKey annotations (gpuAllocationOf) when it has them; a Pod kube-
// scheduler has assumed onto this node (so nodeInfo.Pods already includes it) but has
// not bound yet carries no such annotation, so pending is consulted for it instead
// (round1 レビューの correctness Must: without this, a Pod's GPU choice would be
// invisible to a second Pod's Filter/Reserve/Score until the first Pod's asynchronous
// Bind completes, letting the second Pod double-book the same GPU share).
//
// It is a method on the table, rather than a function taking it, so that a caller
// chooses between this and settledNodeState — the one decision a caller has to make
// about the table — instead of also having to hand it over (gpuSharePlugin.Filter is
// this one's only caller: see settledNodeState for why Filter must use this one).
func (p *pendingGPUAllocations) nodeState(nodeInfo *framework.NodeInfo) (NodeState, error) {
	state, _, err := p.nodeStateAndStillPending(nodeInfo)
	return state, err
}

// settledNodeState is nodeState, and additionally retires the entries that nodeInfo
// shows are no longer standing in for anything: a Pod whose GPU choice is now readable
// off its own annotation (gpuAllocationOf answers for it from here on), and a Pod that
// is no longer on the node at all (completed and deleted, or placed elsewhere). It is
// how an entry is removed when no plugin hook says so — Unreserve covers only a choice
// the framework itself abandons.
//
// Only a caller holding an authoritative nodeInfo — one with every Pod kube-scheduler
// believes is on the node — may use it, which is why Filter uses nodeState instead:
// kube-scheduler hands Filter a modified copy of a node when DefaultPreemption asks
// "would this Pod fit if these victims were evicted", and retiring an entry because
// such a copy does not show its Pod would put that Pod's GPU choice out of sight while
// its Bind is still in flight — exactly the double-booking window keeping the entry
// past Bind exists to close (pendingGPUAllocations' doc comment). Score and Reserve are
// called with the scheduling cycle's own snapshot, so they use this one.
func (p *pendingGPUAllocations) settledNodeState(nodeInfo *framework.NodeInfo) (NodeState, error) {
	state, stillPending, err := p.nodeStateAndStillPending(nodeInfo)
	if err != nil {
		return NodeState{}, err
	}
	p.keepOnly(nodeInfo.Node().Name, stillPending)
	return state, nil
}

// nodeStateAndStillPending is the one pass over nodeInfo.Pods both of the above need:
// it reads each Pod's GPU allocation off its annotations, falling back to this table,
// and collects the Pods that still have nothing but this table to speak for them.
func (p *pendingGPUAllocations) nodeStateAndStillPending(nodeInfo *framework.NodeInfo) (NodeState, map[types.UID]struct{}, error) {
	node := nodeInfo.Node()
	cpuFree := nodeInfo.Allocatable.MilliCPU - nodeInfo.Requested.MilliCPU

	count, ok := nodeInfo.Allocatable.ScalarResources[v1.ResourceName(CountAnnotationKey)]
	if !ok {
		return NodeState{MilliCPUFree: cpuFree}, nil, nil
	}
	free := make([]int64, count)
	for i := range free {
		free[i] = gpuCapacityMilli
	}
	stillPending := make(map[types.UID]struct{})
	for _, podInfo := range nodeInfo.Pods {
		indexes, milli, err := gpuAllocationOf(podInfo.Pod)
		if err != nil {
			return NodeState{}, nil, fmt.Errorf("fgd.pendingGPUAllocations: node %s: %w", node.Name, err)
		}
		if indexes == nil {
			stillPending[podInfo.Pod.UID] = struct{}{}
			if a, ok := p.get(node.Name, podInfo.Pod.UID); ok {
				indexes, milli = a.indexes, a.milli
			}
		}
		for _, idx := range indexes {
			if idx < 0 || int64(idx) >= count {
				return NodeState{}, nil, fmt.Errorf("fgd.pendingGPUAllocations: node %s: pod %s/%s names GPU %d but the node has %d", node.Name, podInfo.Pod.Namespace, podInfo.Pod.Name, idx, count)
			}
			free[idx] -= milli
		}
	}
	return NodeState{MilliCPUFree: cpuFree, GPUFreeMilli: free}, stillPending, nil
}

// gpuAllocationOf reads a bound Pod's own placement back from its annotations
// (IndexAnnotationKey, written by gpuSharePlugin.Bind): which GPU indexes it occupies,
// and how much of each (MilliAnnotationKey). It returns nil, 0, nil for a Pod with no
// IndexAnnotationKey annotation (not placed on any GPU, whether because it never asked
// for one or because it has not reached Bind yet).
func gpuAllocationOf(pod *v1.Pod) (indexes []int, milli int64, err error) {
	indexRaw, ok := pod.Annotations[IndexAnnotationKey]
	if !ok || indexRaw == "" {
		return nil, 0, nil
	}
	milliRaw, ok := pod.Annotations[MilliAnnotationKey]
	if !ok {
		return nil, 0, fmt.Errorf("%s is set but %s is missing on pod %s/%s", IndexAnnotationKey, MilliAnnotationKey, pod.Namespace, pod.Name)
	}
	milli, err = strconv.ParseInt(milliRaw, 10, 64)
	if err != nil {
		return nil, 0, fmt.Errorf("invalid %s annotation %q on pod %s/%s: %w", MilliAnnotationKey, milliRaw, pod.Namespace, pod.Name, err)
	}
	for _, part := range strings.Split(indexRaw, "-") {
		idx, err := strconv.Atoi(part)
		if err != nil {
			return nil, 0, fmt.Errorf("invalid GPU index %q in %s %q on pod %s/%s: %w", part, IndexAnnotationKey, indexRaw, pod.Namespace, pod.Name, err)
		}
		indexes = append(indexes, idx)
	}
	return indexes, milli, nil
}
