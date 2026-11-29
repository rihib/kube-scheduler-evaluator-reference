package fgd

import (
	"fmt"
	"strconv"
	"strings"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

// MilliAnnotationKey, CountAnnotationKey and IndexAnnotationKey name a Pod's GPU
// request and placement (decisions.md "GPU の annotation の形"): the same keys
// evaluator's internal/cluster/pod package uses for the Pod side (that package is
// internal to the evaluator module and so cannot be imported from here; the string
// values are the contract, shared by construction with scenarios/clusterdata's
// identical constants). A Node's GPU count is not one of these Pod annotations: it is
// a capacity/allocatable scalar resource under CountAnnotationKey's own name
// (scenarios/clusterdata's buildInputVersionNode; nodeStateFromNodeInfo below reads
// it off nodeInfo.Allocatable, not off the Node's annotations).
const (
	MilliAnnotationKey = "alibabacloud.com/gpu-milli"
	CountAnnotationKey = "alibabacloud.com/gpu-count"
	IndexAnnotationKey = "alibabacloud.com/gpu-index"
)

// RequestFromAnnotations reads a resource request the way FGD's fragmentation and
// score calculations see it (Request), out of a Pod's (or a ReplicaSet template's)
// own containers and annotations: CPU summed over every container's Requests, and, if
// annotations carries MilliAnnotationKey, how much of a GPU is wanted and how many
// (decisions.md "GPU の annotation の形"). It is exported so that both requestFromPod
// (a bound/scheduled Pod) and cmd/run's gpuRequestsFromEvents (a ReplicaSet template,
// before any Pod exists) build a Request the same way, instead of each reimplementing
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

// requestFromPod is RequestFromAnnotations for a bound/scheduled Pod, with the Pod's
// own namespace/name added to any error for context.
func requestFromPod(pod *v1.Pod) (Request, error) {
	req, err := RequestFromAnnotations(pod.Spec.Containers, pod.Annotations)
	if err != nil {
		return Request{}, fmt.Errorf("pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}
	return req, nil
}

// nodeStateFromNodeInfo builds the NodeState FGD's pure functions need out of
// nodeInfo: free CPU from kube-scheduler's own Allocatable/Requested accounting (the
// same figures the default NodeResourcesFit Filter uses, so this port's view of "free"
// never disagrees with the Filter that actually enforces it), and, if the node's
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
// Bind completes, letting the second Pod double-book the same GPU share). Entries are
// retired separately, by settlePendingAllocations.
func nodeStateFromNodeInfo(nodeInfo *framework.NodeInfo, pending *pendingGPUAllocations) (NodeState, error) {
	node := nodeInfo.Node()
	cpuFree := nodeInfo.Allocatable.MilliCPU - nodeInfo.Requested.MilliCPU

	count, ok := nodeInfo.Allocatable.ScalarResources[v1.ResourceName(CountAnnotationKey)]
	if !ok {
		return NodeState{MilliCPUFree: cpuFree}, nil
	}
	free := make([]int64, count)
	for i := range free {
		free[i] = gpuCapacityMilli
	}
	for _, podInfo := range nodeInfo.Pods {
		indexes, milli, err := gpuAllocationOf(podInfo.Pod)
		if err != nil {
			return NodeState{}, fmt.Errorf("fgd.nodeStateFromNodeInfo: node %s: %w", node.Name, err)
		}
		if indexes == nil {
			if a, ok := pending.get(node.Name, podInfo.Pod.UID); ok {
				indexes, milli = a.indexes, a.milli
			}
		}
		for _, idx := range indexes {
			if idx < 0 || int64(idx) >= count {
				return NodeState{}, fmt.Errorf("fgd.nodeStateFromNodeInfo: node %s: pod %s/%s names GPU %d but the node has %d", node.Name, podInfo.Pod.Namespace, podInfo.Pod.Name, idx, count)
			}
			free[idx] -= milli
		}
	}
	return NodeState{MilliCPUFree: cpuFree, GPUFreeMilli: free}, nil
}

// settlePendingAllocations retires the pending entries nodeInfo shows are no longer
// standing in for anything: a Pod whose GPU choice is now readable off its own
// annotation (gpuAllocationOf answers for it from here on), and a Pod that is no longer
// on the node at all (completed and deleted, or placed elsewhere). It is how an entry
// is removed when no plugin hook says so — Unreserve covers only a choice the framework
// itself abandons.
//
// It must be called with an authoritative nodeInfo: one holding every Pod
// kube-scheduler believes is on the node. kube-scheduler hands Filter a modified copy
// of a node when DefaultPreemption asks "would this Pod fit if these victims were
// evicted", and retiring an entry because such a copy does not show its Pod would put
// that Pod's GPU choice out of sight while its Bind is still in flight — exactly the
// double-booking window keeping the entry past Bind exists to close
// (pendingGPUAllocations' doc comment). Score and Reserve are called with the
// scheduling cycle's own snapshot, so they are where this belongs; Filter is not.
//
// A Pod whose annotations cannot be read at all keeps its entry: nodeStateFromNodeInfo,
// which every caller of this runs on the same nodeInfo, turns that into the error status
// the Pod's scheduling deserves, and retiring an entry on the way there would be the one
// decision this function must never get wrong.
func settlePendingAllocations(nodeInfo *framework.NodeInfo, pending *pendingGPUAllocations) {
	stillPending := make(map[types.UID]struct{})
	for _, podInfo := range nodeInfo.Pods {
		if indexes, _, err := gpuAllocationOf(podInfo.Pod); err != nil || indexes == nil {
			stillPending[podInfo.Pod.UID] = struct{}{}
		}
	}
	pending.keepOnly(nodeInfo.Node().Name, stillPending)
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
