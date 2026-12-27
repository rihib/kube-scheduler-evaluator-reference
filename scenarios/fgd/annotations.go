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
	return requestsFromEvents(events, func(*appsv1.ReplicaSet) bool { return true })
}

// BaseRequestsFromEvents is RequestsFromEvents without the Pods an experiment added to
// the trace's own (alibaba.MarkAdded): the Pods public FGD implementation builds its
// arrival task distribution from.
func BaseRequestsFromEvents(events []definition.Event) ([]fragmentation.Request, error) {
	return requestsFromEvents(events, func(rs *appsv1.ReplicaSet) bool { return !alibaba.IsAdded(rs) })
}

func requestsFromEvents(events []definition.Event, keep func(*appsv1.ReplicaSet) bool) ([]fragmentation.Request, error) {
	var requests []fragmentation.Request
	for _, e := range events {
		rs, ok := e.Object().(*appsv1.ReplicaSet)
		if !ok || !keep(rs) {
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

func requestFromPod(pod *v1.Pod) (fragmentation.Request, error) {
	req, err := RequestFromAnnotations(pod.Spec.Containers, pod.Annotations)
	if err != nil {
		return fragmentation.Request{}, fmt.Errorf("pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}
	return req, nil
}

// The free CPU comes from kube-scheduler's own Allocatable/Requested accounting (the
// same figures the default NodeResourcesFit Filter uses, so this port's view of "free"
// never disagrees with the Filter that actually enforces it).
//
// A Pod kube-scheduler has assumed onto this
// node (so nodeInfo.Pods already includes it) but has not bound yet carries no GPU
// annotation, so pending is consulted for it instead. Without this, a Pod's GPU choice
// would be invisible to a second Pod's Filter/Reserve/Score until the first Pod's
// asynchronous Bind completes, letting the second Pod double-book the same GPU share.
func (p *pendingGPUAllocations) nodeState(nodeInfo *framework.NodeInfo) (fragmentation.NodeState, error) {
	state, _, err := p.nodeStateAndStillPending(nodeInfo)
	return state, err
}

// Only a caller holding an authoritative nodeInfo — one with every Pod kube-scheduler
// believes is on the node — may use it: retiring an entry because a nodeInfo does not
// show its Pod would put that Pod's GPU choice out of sight while its Bind is still in
// flight — exactly the double-booking window keeping the entry past Bind exists to close
// (pendingGPUAllocations' doc comment). Score and Reserve are called with the scheduling
// cycle's own snapshot, so they use this one. Filter uses nodeState instead, because
// kube-scheduler may hand it a modified copy of a node, with Pods added or removed to
// ask "would this Pod fit then".
func (p *pendingGPUAllocations) settledNodeState(nodeInfo *framework.NodeInfo) (fragmentation.NodeState, error) {
	state, stillPending, err := p.nodeStateAndStillPending(nodeInfo)
	if err != nil {
		return fragmentation.NodeState{}, err
	}
	p.keepOnly(nodeInfo.Node().Name, stillPending)
	return state, nil
}

// The returned state may be shared with other callers, so its slices must not be changed.
func (p *pendingGPUAllocations) nodeStateAndStillPending(nodeInfo *framework.NodeInfo) (fragmentation.NodeState, map[types.UID]struct{}, error) {
	name := nodeInfo.Node().Name
	if v, ok := p.settled.Load(name); ok {
		if s := v.(settledState); s.generation == nodeInfo.Generation {
			return s.state, nil, nil
		}
	}
	state, stillPending, err := p.computeNodeState(nodeInfo)
	if err == nil && len(stillPending) == 0 {
		p.settled.Store(name, settledState{generation: nodeInfo.Generation, state: state})
	}
	return state, stillPending, err
}

func (p *pendingGPUAllocations) computeNodeState(nodeInfo *framework.NodeInfo) (fragmentation.NodeState, map[types.UID]struct{}, error) {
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
	var gpuPods []fragmentation.Request
	for _, podInfo := range nodeInfo.Pods {
		podRequest, err := requestFromPod(podInfo.Pod)
		if err != nil {
			return fragmentation.NodeState{}, nil, fmt.Errorf("fgd.pendingGPUAllocations: node %s: %w", node.Name, err)
		}
		if podRequest.GPUCount > 0 {
			gpuPods = append(gpuPods, podRequest)
		}
		indexes, milli, err := alibaba.PlacementOf(podInfo.Pod)
		if err != nil {
			return fragmentation.NodeState{}, nil, fmt.Errorf("fgd.pendingGPUAllocations: node %s: %w", node.Name, err)
		}
		if indexes == nil && podRequest.GPUCount > 0 {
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
	return fragmentation.NodeState{MilliCPUFree: cpuFree, GPUType: gpuType, GPUFreeMilli: free, GPUPods: gpuPods}, stillPending, nil
}
