package fgd

import (
	"fmt"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/kubernetes/pkg/scheduler/framework"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

// RequestFromAnnotations reads a resource request the way FGD's fragmentation and
// score calculations see it (Request), out of a Pod's (or a ReplicaSet template's)
// own containers and annotations: CPU summed over every container's Requests, and, if
// annotations asks for a GPU (alibaba.RequestOf), how much of a GPU is wanted and how
// many. It is exported so that both requestFromPod (a bound/scheduled Pod) and
// RequestsFromEvents (a ReplicaSet template, before any Pod exists) build a Request the
// same way: two copies would silently drift the moment the annotation format changes in
// only one of them.
//
// A share outside 1 to alibaba.GPUMilli is rejected here, at the one place every
// Request is built, rather than being carried silently into fragmentation and score
// calculations that assume it always holds.
//
// GPUType is the model named by alibaba.ModelKey, or "" when the Pod names none.
func RequestFromAnnotations(containers []v1.Container, annotations map[string]string) (fragmentation.Request, error) {
	var milliCPU int64
	for _, c := range containers {
		milliCPU += c.Resources.Requests.Cpu().MilliValue()
	}

	gpuType := annotations[alibaba.ModelKey]
	milli, count, err := alibaba.RequestOf(annotations)
	if err != nil {
		return fragmentation.Request{}, fmt.Errorf("fgd.RequestFromAnnotations: %w", err)
	}
	return fragmentation.Request{MilliCPU: milliCPU, MilliGPU: milli, GPUCount: count, GPUType: gpuType}, nil
}

// RequestsFromEvents reads every Pod an input version submits as a fragmentation.Request, in
// submission order, out of the Create events whose Object is a ReplicaSet of one Pod.
// Events of other objects (nodes, say) carry no such request and are skipped.
//
// It is exported so that the scheduler's registration and a replay of a recorded run
// (the fragmentation measurement) build the same distribution from the same input the
// same way. Both already depend on this package.
func RequestsFromEvents(events []definition.Event) ([]fragmentation.Request, error) {
	var requests []fragmentation.Request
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
func requestFromPod(pod *v1.Pod) (fragmentation.Request, error) {
	req, err := RequestFromAnnotations(pod.Spec.Containers, pod.Annotations)
	if err != nil {
		return fragmentation.Request{}, fmt.Errorf("pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}
	return req, nil
}

// nodeState builds the fragmentation.NodeState FGD's pure functions need out of nodeInfo: free CPU
// from kube-scheduler's own Allocatable/Requested accounting (the same figures the
// default NodeResourcesFit Filter uses, so this port's view of "free" never disagrees
// with the Filter that actually enforces it), and, if the node has GPUs
// (alibaba.NodeGPUCount), the free share of each of them, computed from scratch each
// call by subtracting every bound Pod's allocation from alibaba.GPUMilli. A node with
// no GPU gets a nil GPUFreeMilli.
//
// Each bound Pod's allocation is read back from its own annotations
// (alibaba.PlacementOf) when it has them; a Pod kube-scheduler has assumed onto this
// node (so nodeInfo.Pods already includes it) but has not bound yet carries no such
// annotation, so pending is consulted for it instead. Without this, a Pod's GPU choice
// would be invisible to a second Pod's Filter/Reserve/Score until the first Pod's
// asynchronous Bind completes, letting the second Pod double-book the same GPU share.
//
// It is a method on the table, rather than a function taking it, so that a caller
// chooses between this and settledNodeState — the one decision a caller has to make
// about the table — instead of also having to hand it over (gpuSharePlugin.Filter is
// this one's only caller: see settledNodeState for why Filter must use this one).
func (p *pendingGPUAllocations) nodeState(nodeInfo *framework.NodeInfo) (fragmentation.NodeState, error) {
	state, _, err := p.nodeStateAndStillPending(nodeInfo)
	return state, err
}

// settledNodeState is nodeState, and additionally retires the entries that nodeInfo
// shows are no longer standing in for anything: a Pod whose GPU choice is now readable
// off its own annotation (alibaba.PlacementOf answers for it from here on), and a Pod
// that is no longer on the node at all (completed and deleted, or placed elsewhere). It
// is how an entry is removed when no plugin hook says so — Unreserve covers only a
// choice the framework itself abandons.
//
// Only a caller holding an authoritative nodeInfo — one with every Pod kube-scheduler
// believes is on the node — may use it, which is why Filter uses nodeState instead:
// kube-scheduler hands Filter a modified copy of a node when DefaultPreemption asks
// "would this Pod fit if these victims were evicted", and retiring an entry because
// such a copy does not show its Pod would put that Pod's GPU choice out of sight while
// its Bind is still in flight — exactly the double-booking window keeping the entry
// past Bind exists to close (pendingGPUAllocations' doc comment). Score and Reserve are
// called with the scheduling cycle's own snapshot, so they use this one.
func (p *pendingGPUAllocations) settledNodeState(nodeInfo *framework.NodeInfo) (fragmentation.NodeState, error) {
	state, stillPending, err := p.nodeStateAndStillPending(nodeInfo)
	if err != nil {
		return fragmentation.NodeState{}, err
	}
	p.keepOnly(nodeInfo.Node().Name, stillPending)
	return state, nil
}

// nodeStateAndStillPending is the one pass over nodeInfo.Pods both of the above need:
// it reads each Pod's GPU allocation off its annotations, falling back to this table,
// and collects the Pods that still have nothing but this table to speak for them.
func (p *pendingGPUAllocations) nodeStateAndStillPending(nodeInfo *framework.NodeInfo) (fragmentation.NodeState, map[types.UID]struct{}, error) {
	node := nodeInfo.Node()
	cpuFree := nodeInfo.Allocatable.MilliCPU - nodeInfo.Requested.MilliCPU

	gpuType := node.Labels[alibaba.ModelKey]
	count, err := alibaba.NodeGPUCount(node)
	if err != nil {
		return fragmentation.NodeState{}, nil, fmt.Errorf("fgd.pendingGPUAllocations: %w", err)
	}
	if count == 0 {
		return fragmentation.NodeState{MilliCPUFree: cpuFree, GPUType: gpuType}, nil, nil
	}
	free := make([]int64, count)
	for i := range free {
		free[i] = alibaba.GPUMilli
	}
	stillPending := make(map[types.UID]struct{})
	for _, podInfo := range nodeInfo.Pods {
		indexes, milli, err := alibaba.PlacementOf(podInfo.Pod)
		if err != nil {
			return fragmentation.NodeState{}, nil, fmt.Errorf("fgd.pendingGPUAllocations: node %s: %w", node.Name, err)
		}
		if indexes == nil {
			stillPending[podInfo.Pod.UID] = struct{}{}
			if a, ok := p.get(node.Name, podInfo.Pod.UID); ok {
				indexes, milli = a.indexes, a.milli
			}
		}
		for _, idx := range indexes {
			if idx >= count {
				return fragmentation.NodeState{}, nil, fmt.Errorf("fgd.pendingGPUAllocations: node %s: pod %s/%s names GPU %d but the node has %d", node.Name, podInfo.Pod.Namespace, podInfo.Pod.Name, idx, count)
			}
			free[idx] -= milli
		}
	}
	return fragmentation.NodeState{MilliCPUFree: cpuFree, GPUType: gpuType, GPUFreeMilli: free}, stillPending, nil
}
