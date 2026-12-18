package fgd

import (
	"context"
	"fmt"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/kubernetes/pkg/scheduler/framework"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

// GPUChooser chooses which of a node's GPUs a request takes, among the GPUs the request
// fits on, or returns ErrDoesNotFit.
type GPUChooser func(node fragmentation.NodeState, req fragmentation.Request) ([]int, error)

type gpuSharePlugin struct {
	handle  framework.Handle
	choose  GPUChooser
	pending *pendingGPUAllocations
}

var _ framework.FilterPlugin = &gpuSharePlugin{}
var _ framework.ReservePlugin = &gpuSharePlugin{}
var _ framework.BindPlugin = &gpuSharePlugin{}

func (p *gpuSharePlugin) Name() string { return GPUShareName }

func (p *gpuSharePlugin) Filter(_ context.Context, _ *framework.CycleState, pod *v1.Pod, nodeInfo *framework.NodeInfo) *framework.Status {
	req, err := requestFromPod(pod)
	if err != nil {
		return framework.AsStatus(err)
	}
	if req.GPUCount == 0 {
		return nil
	}
	node, err := p.pending.nodeState(nodeInfo)
	if err != nil {
		return framework.AsStatus(err)
	}
	if !fits(node, req) {
		return framework.NewStatus(framework.Unschedulable, fmt.Sprintf("fgd: node %s has no GPU free capacity for the pod's request", nodeInfo.Node().Name))
	}
	return nil
}

func fits(node fragmentation.NodeState, req fragmentation.Request) bool {
	if req.GPUCount == 1 && req.MilliGPU < gpuCapacityMilli {
		for _, free := range node.GPUFreeMilli {
			if free >= req.MilliGPU {
				return true
			}
		}
		return false
	}
	idle := 0
	for _, free := range node.GPUFreeMilli {
		if free == gpuCapacityMilli {
			idle++
		}
	}
	return idle >= req.GPUCount
}

// Reserve cannot write the Pod's
// annotations itself: it runs inside kube-scheduler's synchronous scheduling cycle,
// which this evaluator's event loop is itself waiting on, so a Patch call from there
// back into the same (single-threaded, in-process) fake API server never returns.
// Bind, by contrast, is where every plugin (including the in-tree DefaultBinder this
// one replaces, see Plugins' Bind.Disabled) is expected to talk to the API server, and
// evaluator's fake "pods/binding" reactor copies a Binding's own annotations onto the
// Pod the same way a real kube-apiserver does — the one write this port needs.
const gpuIndexesStateKey framework.StateKey = "fgd-gpu-indexes"

type gpuIndexesStateData struct {
	indexes []int
	milli   int64
}

func (d *gpuIndexesStateData) Clone() framework.StateData { return d }

func (p *gpuSharePlugin) Reserve(_ context.Context, state *framework.CycleState, pod *v1.Pod, nodeName string) *framework.Status {
	req, err := requestFromPod(pod)
	if err != nil {
		return framework.AsStatus(err)
	}
	if req.GPUCount == 0 {
		return nil
	}
	nodeInfo, err := p.handle.SnapshotSharedLister().NodeInfos().Get(nodeName)
	if err != nil {
		return framework.AsStatus(fmt.Errorf("fgd.gpuSharePlugin.Reserve: %w", err))
	}
	node, err := p.pending.settledNodeState(nodeInfo)
	if err != nil {
		return framework.AsStatus(err)
	}
	gpuIndexes, err := p.choose(node, req)
	if err != nil {
		return framework.AsStatus(fmt.Errorf("fgd.gpuSharePlugin.Reserve: node %s no longer fits the pod's request: %w", nodeName, err))
	}
	state.Write(gpuIndexesStateKey, &gpuIndexesStateData{indexes: gpuIndexes, milli: req.MilliGPU})
	p.pending.set(nodeName, pod.UID, gpuIndexes, req.MilliGPU)
	return nil
}

// Unreserve undoes Reserve's pending.set: this Pod's GPU choice is abandoned (a later
// plugin's Reserve failed, or this Pod is being rescheduled), so it must stop being
// counted against the node's free GPU share. pending.keepOnly would retire the same
// entry on its own (the abandoned Pod is forgotten from kube-scheduler's cache, so the
// next look at that node no longer finds it), but only whenever that next look happens;
// here the framework says the choice is abandoned, so there is nothing to wait for.
func (p *gpuSharePlugin) Unreserve(_ context.Context, _ *framework.CycleState, pod *v1.Pod, nodeName string) {
	p.pending.delete(nodeName, pod.UID)
}

// Bind binds pod to nodeName (public FGD implementation's SimonPlugin,
// pkg/simulator/plugin/simon.go, plays the same role: a Bind plugin that both commits
// the scheduling decision and, through it, the GPU allocation). It replaces
// DefaultBinder in this port's profile (Plugins' Bind.Disabled), doing exactly what
// DefaultBinder does — create a v1.Binding naming nodeName as the Pod's target — but
// also carrying gpuIndexesStateKey's GPU choice (if Reserve wrote one) as the
// Binding's own annotations, the one write this port makes to the Pod's GPU
// allocation (gpuIndexesStateKey's doc comment).
func (p *gpuSharePlugin) Bind(ctx context.Context, state *framework.CycleState, pod *v1.Pod, nodeName string) *framework.Status {
	binding := &v1.Binding{
		ObjectMeta: metav1.ObjectMeta{Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID},
		Target:     v1.ObjectReference{Kind: "Node", Name: nodeName},
	}
	if data, err := state.Read(gpuIndexesStateKey); err == nil {
		gd := data.(*gpuIndexesStateData)
		allocation := make(map[string]int64, len(gd.indexes))
		for _, idx := range gd.indexes {
			allocation[adapter.Key(alibaba.Kind, idx)] = gd.milli
		}
		if err := (alibaba.Adapter{}).WriteAllocation(binding, definition.NewResources(allocation)); err != nil {
			return framework.AsStatus(fmt.Errorf("fgd.gpuSharePlugin.Bind: %w", err))
		}
	}
	if err := p.handle.ClientSet().CoreV1().Pods(binding.Namespace).Bind(ctx, binding, metav1.CreateOptions{}); err != nil {
		return framework.AsStatus(err)
	}
	return nil
}

type fgdScorePlugin struct {
	handle  framework.Handle
	dist    fragmentation.Distribution
	pending *pendingGPUAllocations
}

var _ framework.ScorePlugin = &fgdScorePlugin{}

func (p *fgdScorePlugin) Name() string { return FGDScoreName }

func (p *fgdScorePlugin) Score(_ context.Context, _ *framework.CycleState, pod *v1.Pod, nodeName string) (int64, *framework.Status) {
	req, err := requestFromPod(pod)
	if err != nil {
		return 0, framework.AsStatus(err)
	}
	nodeInfo, err := p.handle.SnapshotSharedLister().NodeInfos().Get(nodeName)
	if err != nil {
		return 0, framework.AsStatus(fmt.Errorf("fgd.fgdScorePlugin.Score: %w", err))
	}
	node, err := p.pending.settledNodeState(nodeInfo)
	if err != nil {
		return 0, framework.AsStatus(err)
	}
	score, _, err := ScoreAndGPUIndexes(node, req, p.dist)
	if err != nil {
		return 0, framework.AsStatus(fmt.Errorf("fgd.fgdScorePlugin.Score: node %s no longer fits the pod's request: %w", nodeName, err))
	}
	return score, nil
}

func (p *fgdScorePlugin) ScoreExtensions() framework.ScoreExtensions { return nil }

type nodeScorePlugin struct {
	handle  framework.Handle
	scorer  NodeScorer
	pending *pendingGPUAllocations
}

var _ framework.ScorePlugin = &nodeScorePlugin{}

func (p *nodeScorePlugin) Name() string { return p.scorer.Name }

func (p *nodeScorePlugin) Score(_ context.Context, _ *framework.CycleState, pod *v1.Pod, nodeName string) (int64, *framework.Status) {
	req, err := requestFromPod(pod)
	if err != nil {
		return 0, framework.AsStatus(err)
	}
	nodeInfo, err := p.handle.SnapshotSharedLister().NodeInfos().Get(nodeName)
	if err != nil {
		return 0, framework.AsStatus(fmt.Errorf("fgd.nodeScorePlugin.Score: %w", err))
	}
	node, err := p.pending.settledNodeState(nodeInfo)
	if err != nil {
		return 0, framework.AsStatus(err)
	}
	score, err := p.scorer.Score(node, req)
	if err != nil {
		return 0, framework.AsStatus(fmt.Errorf("fgd.nodeScorePlugin.Score: %s: node %s: %w", p.scorer.Name, nodeName, err))
	}
	return score, nil
}

func (p *nodeScorePlugin) ScoreExtensions() framework.ScoreExtensions {
	if p.scorer.Normalize == nil {
		return nil
	}
	return p
}

func (p *nodeScorePlugin) NormalizeScore(_ context.Context, _ *framework.CycleState, _ *v1.Pod, scores framework.NodeScoreList) *framework.Status {
	values := make([]int64, len(scores))
	for i, s := range scores {
		values[i] = s.Score
	}
	p.scorer.Normalize(values)
	for i := range scores {
		scores[i].Score = values[i]
	}
	return nil
}
