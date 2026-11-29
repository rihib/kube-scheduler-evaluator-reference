package fgd

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apiruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/kubernetes/pkg/scheduler"
	schedulerapi "k8s.io/kubernetes/pkg/scheduler/apis/config"
	schedulerlatest "k8s.io/kubernetes/pkg/scheduler/apis/config/latest"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/names"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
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

// GPUShareName and FGDScoreName are this port's out-of-tree plugin names, registered
// by Registry and referenced by Plugins' PluginSets.
const (
	GPUShareName = "GPUShare"
	FGDScoreName = "FGDScore"
)

// Registry registers this port's two out-of-tree plugins (public FGD implementation's
// GpuSharePlugin and FGDScorePlugin) for scheduler.WithFrameworkOutOfTreeRegistry.
// dist is shared by both: GPUShareName's Reserve step and FGDScoreName's Score step
// must choose the same GPU indexes for the same (node, request) (units/U05.md "移植が
// 正しいか"), which only holds if they consult the same arrival task distribution.
func Registry(dist Distribution) frameworkruntime.Registry {
	return frameworkruntime.Registry{
		GPUShareName: func(_ context.Context, _ apiruntime.Object, h framework.Handle) (framework.Plugin, error) {
			return &gpuSharePlugin{handle: h, dist: dist}, nil
		},
		FGDScoreName: func(_ context.Context, _ apiruntime.Object, h framework.Handle) (framework.Plugin, error) {
			return &fgdScorePlugin{handle: h, dist: dist}, nil
		},
	}
}

// profile builds the KubeSchedulerProfile this port runs with (decisions.md "Score は
// FGD だけを有効にする。既定の Filter（CPU とメモリ）は残す"): kube-scheduler's own
// fully-defaulted default profile (schedulerlatest.Default, the same defaulting
// cmd/kube-scheduler applies to a KubeSchedulerConfiguration file — including the
// typed PluginConfig.Args every in-tree plugin that needs one requires, which
// scheduler.New does not fill in on its own), with GPUShareName added at Filter and
// Reserve (so GPU-sharing fit-checking and bookkeeping runs alongside the default
// Filters, instead of replacing them) and Score replaced by FGDScoreName alone (every
// in-tree Score contribution is disabled with the "*" wildcard, then FGDScoreName is
// enabled).
func profile(schedulerName string) (schedulerapi.KubeSchedulerProfile, error) {
	cfg, err := schedulerlatest.Default()
	if err != nil {
		return schedulerapi.KubeSchedulerProfile{}, fmt.Errorf("fgd.profile: failed to build kube-scheduler's default configuration: %w", err)
	}
	p := cfg.Profiles[0]
	p.SchedulerName = schedulerName
	p.Plugins.Filter.Enabled = append(p.Plugins.Filter.Enabled, schedulerapi.Plugin{Name: GPUShareName})
	p.Plugins.Reserve.Enabled = append(p.Plugins.Reserve.Enabled, schedulerapi.Plugin{Name: GPUShareName})
	p.Plugins.Score = schedulerapi.PluginSet{
		Disabled: []schedulerapi.Plugin{{Name: "*"}},
		Enabled:  []schedulerapi.Plugin{{Name: FGDScoreName, Weight: 1}},
	}
	// gpuSharePlugin.Bind replaces DefaultBinder (its doc comment): DefaultBinder is
	// enabled via MultiPoint, so it must be named here to keep it out of the expanded
	// Bind list, or both binders would run (the first one to succeed wins, silently
	// leaving the other's work undone).
	p.Plugins.Bind = schedulerapi.PluginSet{
		Disabled: []schedulerapi.Plugin{{Name: names.DefaultBinder}},
		Enabled:  []schedulerapi.Plugin{{Name: GPUShareName}},
	}
	return p, nil
}

// SchedulerOptions returns the registry and scheduler.Options that run FGD under
// kube-scheduler on schedulerName (Implementation Decisions "FGD の移植"), for
// definition.NewScenario's registry and opts parameters (units/U04.md
// KubeSchedulerSpec).
func SchedulerOptions(schedulerName string, dist Distribution) (frameworkruntime.Registry, []scheduler.Option, error) {
	p, err := profile(schedulerName)
	if err != nil {
		return nil, nil, err
	}
	return Registry(dist), []scheduler.Option{scheduler.WithProfiles(p)}, nil
}

// requestFromPod reads a Pod's resource request the way FGD's fragmentation and score
// calculations see it (Request): CPU summed over every container's Requests, and, if
// the Pod carries MilliAnnotationKey, how much of a GPU it wants and how many
// (decisions.md "GPU の annotation の形"). GPUType is always "" (decisions.md's Out of
// Scope lists GPU model constraints as out of scope: the dataset this experiment runs
// has no constrained Pod, so this port does not reconstruct a Pod's GPU-model
// constraint from its node affinity — the default NodeAffinity Filter plugin, which
// stays enabled via Plugins' MultiPoint list, already keeps a constrained Pod off a
// node of the wrong model before Filter or Score ever sees it).
func requestFromPod(pod *v1.Pod) (Request, error) {
	var milliCPU int64
	for _, c := range pod.Spec.Containers {
		milliCPU += c.Resources.Requests.Cpu().MilliValue()
	}

	milliRaw, hasMilli := pod.Annotations[MilliAnnotationKey]
	if !hasMilli {
		return Request{MilliCPU: milliCPU}, nil
	}
	milli, err := strconv.ParseInt(milliRaw, 10, 64)
	if err != nil {
		return Request{}, fmt.Errorf("fgd.requestFromPod: invalid %s annotation %q on pod %s/%s: %w", MilliAnnotationKey, milliRaw, pod.Namespace, pod.Name, err)
	}
	count := 1
	if countRaw, ok := pod.Annotations[CountAnnotationKey]; ok {
		count, err = strconv.Atoi(countRaw)
		if err != nil {
			return Request{}, fmt.Errorf("fgd.requestFromPod: invalid %s annotation %q on pod %s/%s: %w", CountAnnotationKey, countRaw, pod.Namespace, pod.Name, err)
		}
	}
	return Request{MilliCPU: milliCPU, MilliGPU: milli, GPUCount: count}, nil
}

// nodeStateFromNodeInfo builds the NodeState FGD's pure functions need out of
// nodeInfo: free CPU from kube-scheduler's own Allocatable/Requested accounting (the
// same figures the default NodeResourcesFit Filter uses, so this port's view of "free"
// never disagrees with the Filter that actually enforces it), and, if the node's
// Allocatable carries a CountAnnotationKey scalar resource (scenarios/clusterdata's
// buildInputVersionNode sets it as a node capacity/allocatable entry, not an
// annotation, precisely so this port can read it straight off nodeInfo.Allocatable
// without any translation), the free share of each of its GPUs, computed from scratch
// each call by subtracting every bound Pod's allocation (read back from its own
// IndexAnnotationKey/MilliAnnotationKey annotations) from gpuCapacityMilli. A node
// with no such scalar resource (not a GPU node) gets a nil GPUFreeMilli.
func nodeStateFromNodeInfo(nodeInfo *framework.NodeInfo) (NodeState, error) {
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
		for _, idx := range indexes {
			if idx < 0 || int64(idx) >= count {
				return NodeState{}, fmt.Errorf("fgd.nodeStateFromNodeInfo: node %s: pod %s/%s names GPU %d but the node has %d", node.Name, podInfo.Pod.Namespace, podInfo.Pod.Name, idx, count)
			}
			free[idx] -= milli
		}
	}
	return NodeState{MilliCPUFree: cpuFree, GPUFreeMilli: free}, nil
}

// gpuAllocationOf reads a bound Pod's own placement back from its annotations
// (IndexAnnotationKey, written by gpuSharePlugin.Reserve below): which GPU indexes it
// occupies, and how much of each (MilliAnnotationKey). It returns nil, 0, nil for a Pod
// with no IndexAnnotationKey annotation (not placed on any GPU, whether because it
// never asked for one or because it has not reached Reserve yet).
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

// gpuSharePlugin is this port of FGD's GPU-sharing bookkeeping (public FGD
// implementation's GpuSharePlugin, pkg/simulator/plugin/open_gpu_share.go): a Filter
// that rejects a node with no GPU fitting the Pod's request, and a Reserve that picks
// which GPU(s) to place it at (via ScoreAndGPUIndexes, the same choice fgdScorePlugin
// scored) and records that choice on the Pod's own IndexAnnotationKey annotation.
type gpuSharePlugin struct {
	handle framework.Handle
	dist   Distribution
}

var _ framework.FilterPlugin = &gpuSharePlugin{}
var _ framework.ReservePlugin = &gpuSharePlugin{}

func (p *gpuSharePlugin) Name() string { return GPUShareName }

func (p *gpuSharePlugin) Filter(_ context.Context, _ *framework.CycleState, pod *v1.Pod, nodeInfo *framework.NodeInfo) *framework.Status {
	req, err := requestFromPod(pod)
	if err != nil {
		return framework.AsStatus(err)
	}
	if req.GPUCount == 0 {
		return nil // no GPU requested; CPU/memory fit is NodeResourcesFit's job, not this plugin's
	}
	node, err := nodeStateFromNodeInfo(nodeInfo)
	if err != nil {
		return framework.AsStatus(err)
	}
	if !fits(node, req) {
		return framework.NewStatus(framework.Unschedulable, fmt.Sprintf("fgd: node %s has no GPU free capacity for the pod's request", nodeInfo.Node().Name))
	}
	return nil
}

// fits reports whether node has enough free GPU capacity for req, the same fit test
// ScoreAndGPUIndexes' two branches use to decide whether a placement exists at all
// (decisions.md "1 枚に満たない要求"/"1 枚以上の要求"), without needing dist or
// computing an actual score: Filter only needs a yes/no answer, and fragmentation
// never affects whether a placement exists, only which one Score/Reserve prefers.
func fits(node NodeState, req Request) bool {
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

// gpuIndexesStateKey is where Reserve stashes its GPU choice in the scheduling
// cycle's CycleState, for Bind to read back (Implementation Decisions "GPU の
// annotation の形"/decisions.md's reactor comment: "gpu-index は、Binding の
// annotation に入れ、書き込みを 1 回にする"). Reserve cannot write the Pod's
// annotations itself: it runs inside kube-scheduler's synchronous scheduling cycle,
// which this evaluator's event loop is itself waiting on, so a Patch call from there
// back into the same (single-threaded, in-process) fake API server never returns.
// Bind, by contrast, is where every plugin (including the in-tree DefaultBinder this
// one replaces, see Plugins' Bind.Disabled) is expected to talk to the API server, and
// evaluator's fake "pods/binding" reactor copies a Binding's own annotations onto the
// Pod the same way a real kube-apiserver does — the one write this port needs.
const gpuIndexesStateKey framework.StateKey = "fgd-gpu-indexes"

// gpuIndexesStateData is the CycleState value gpuIndexesStateKey holds.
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
	node, err := nodeStateFromNodeInfo(nodeInfo)
	if err != nil {
		return framework.AsStatus(err)
	}
	_, gpuIndexes, err := ScoreAndGPUIndexes(node, req, p.dist)
	if err != nil {
		// Filter already confirmed this node fits req, so reaching this means the
		// node's state changed between Filter and Reserve in a way this single-
		// threaded evaluator's event loop (units/U04.md "呼ぶ時機": one event handled
		// at a time) should not allow; surfacing it as an error status rather than
		// silently skipping the Pod keeps that assumption checked.
		return framework.AsStatus(fmt.Errorf("fgd.gpuSharePlugin.Reserve: node %s no longer fits the pod's request: %w", nodeName, err))
	}
	state.Write(gpuIndexesStateKey, &gpuIndexesStateData{indexes: gpuIndexes, milli: req.MilliGPU})
	return nil
}

// Unreserve has nothing to undo: Reserve only writes to this cycle's own CycleState
// (released with the cycle regardless), never to the API server.
func (p *gpuSharePlugin) Unreserve(context.Context, *framework.CycleState, *v1.Pod, string) {}

var _ framework.BindPlugin = &gpuSharePlugin{}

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
		indexStrs := make([]string, len(gd.indexes))
		for i, idx := range gd.indexes {
			indexStrs[i] = strconv.Itoa(idx)
		}
		binding.Annotations = map[string]string{
			IndexAnnotationKey: strings.Join(indexStrs, "-"),
			MilliAnnotationKey: strconv.FormatInt(gd.milli, 10),
		}
	}
	if err := p.handle.ClientSet().CoreV1().Pods(binding.Namespace).Bind(ctx, binding, metav1.CreateOptions{}); err != nil {
		return framework.AsStatus(err)
	}
	return nil
}

// fgdScorePlugin is this port of FGD's score plugin (public FGD implementation's
// FGDScorePlugin, pkg/simulator/plugin/fgd_score.go).
type fgdScorePlugin struct {
	handle framework.Handle
	dist   Distribution
}

var _ framework.ScorePlugin = &fgdScorePlugin{}

func (p *fgdScorePlugin) Name() string { return FGDScoreName }

func (p *fgdScorePlugin) Score(_ context.Context, _ *framework.CycleState, pod *v1.Pod, nodeName string) (int64, *framework.Status) {
	req, err := requestFromPod(pod)
	if err != nil {
		return 0, framework.AsStatus(err)
	}
	if req.GPUCount == 0 {
		// Public FGD implementation's FGDScorePlugin.Score: a Pod with no resource
		// request at all scores every node the same (framework.MaxNodeScore); this
		// port generalizes that to every Pod that does not ask for a GPU, since
		// fragmentation is entirely about GPU capacity and has nothing to rank such a
		// Pod's nodes by.
		return maxScore, nil
	}
	nodeInfo, err := p.handle.SnapshotSharedLister().NodeInfos().Get(nodeName)
	if err != nil {
		return 0, framework.AsStatus(fmt.Errorf("fgd.fgdScorePlugin.Score: %w", err))
	}
	node, err := nodeStateFromNodeInfo(nodeInfo)
	if err != nil {
		return 0, framework.AsStatus(err)
	}
	score, _, err := ScoreAndGPUIndexes(node, req, p.dist)
	if err != nil {
		// Filter (gpuSharePlugin, enabled alongside this plugin by Plugins) already
		// rejected any node that does not fit req, so Score is never called on one;
		// reaching this is the same unexpected-state-change case
		// gpuSharePlugin.Reserve's comment describes.
		return 0, framework.AsStatus(fmt.Errorf("fgd.fgdScorePlugin.Score: node %s no longer fits the pod's request: %w", nodeName, err))
	}
	return score, nil
}

func (p *fgdScorePlugin) ScoreExtensions() framework.ScoreExtensions { return nil }
