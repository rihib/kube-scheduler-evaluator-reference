// Package scenario builds the fgd-tetris experiment's input: the openb trace
// restricted to GPU nodes and non-Pending pods, shrunk node shape by node shape,
// with submission intervals scaled to a target load factor (rho).
package scenario

import (
	"fmt"
	"io"
	"math"
	"math/rand"
	"sort"
	"strings"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/consts"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// alibabacloudGPUMilliKey and alibabacloudGPUCountKey are the pod
// annotations and node capacity/allocatable keys FGD's public
// implementation (hkust-adsl/kubernetes-scheduler-simulator,
// pkg/type/open-gpu-share/utils/const.go) uses to represent GPU requests and
// capacity that are not whole GPUs: a GPU-milli share (1000 == 1 GPU) and a
// GPU count. Using the same keys lets the FGD port read this input without
// any translation.
const (
	alibabacloudGPUMilliKey = "alibabacloud.com/gpu-milli"
	alibabacloudGPUCountKey = "alibabacloud.com/gpu-count"
)

// nodeShapeKey groups openb nodes for shrinking: by GPU count, GPU model, CPU,
// and memory. Nodes with the same GPU count and model still differ in
// CPU/memory in openb (three CPU/memory combinations share 2x P100, for
// instance), so the shape has to include CPU and memory too, or two differently-sized node
// types would be shrunk as if they were interchangeable.
type nodeShapeKey struct {
	gpuCount  int64
	model     string
	cpuMilli  int64
	memoryMiB int64
}

// NodeShapeSummary is how many openb nodes of one shape (GPU count, GPU
// model, CPU, memory) ended up in the shrunk cluster Compose
// built.
type NodeShapeSummary struct {
	GPUCount  int64
	Model     string
	CPUMilli  int64
	MemoryMiB int64
	Count     int
}

// ResourceRho is the load factor (rho,
// definition A) for each of the three resources rho is computed over, and
// their maximum, which is rho itself.
type ResourceRho struct {
	CPUMilli  float64
	MemoryMiB float64
	GPU       float64
}

// Max is rho itself: the maximum of the three resources' ratios.
func (r ResourceRho) Max() float64 {
	return max(r.CPUMilli, r.MemoryMiB, r.GPU)
}

// Summary describes how Compose turned the openb
// trace into one input: which nodes it kept out of the shrunk
// cluster, how many pods ended up in it (and how many were excluded or
// Failed), and the load factor (rho) before and after the interval scaling
// that targets targetRho.
type Summary struct {
	SelectedNodeCount       int
	NodeShapes              []NodeShapeSummary
	UsedPodCount            int
	ExcludedPendingPodCount int
	FailedPodCount          int
	Multiplier              float64
	// SubmissionPeriod is the input's actual submission period
	// (after Multiplier has scaled it), not the openb trace's original
	// period.
	SubmissionPeriod time.Duration
	RhoBeforeScaling ResourceRho
	RhoAfterScaling  ResourceRho
}

// Build reads the openb node and pod CSVs and builds the experiment's input:
// the trace's GPU nodes and its non-Pending pods, composed by Compose.
func Build(
	nodesCSV, podsCSV io.Reader,
	seed int64,
	targetRho, nodeShrinkRatio float64,
) ([]definition.Event, Summary, error) {
	nodes, err := clusterdata.ReadNodes(nodesCSV)
	if err != nil {
		return nil, Summary{}, err
	}
	pods, err := clusterdata.ReadPods(podsCSV)
	if err != nil {
		return nil, Summary{}, err
	}
	return Compose(gpuNodes(nodes), pods, seed, targetRho, nodeShrinkRatio)
}

// gpuNodes keeps the nodes that have at least one GPU. openb publishes one node
// list covering every node whether or not it has a GPU, and the experiment runs
// on the GPU nodes only.
func gpuNodes(nodes []clusterdata.NodeRecord) []clusterdata.NodeRecord {
	var kept []clusterdata.NodeRecord
	for _, n := range nodes {
		if n.GPUCount > 0 {
			kept = append(kept, n)
		}
	}
	return kept
}

// Compose turns openb node and pod rows into one input: a sequence of events
// (node creation, pod creation, and the final node deletion) together with a
// summary of how it was built. Pending pods are left out, the nodes are shrunk
// shape by shape, pods are mixed, and submission intervals are scaled to reach
// targetRho.
//
// seed selects which nodes of each shape are kept when the cluster is
// shrunk by nodeShrinkRatio, and how pods sharing the same creation_time are
// ordered.
func Compose(
	nodeRecords []clusterdata.NodeRecord, allPods []clusterdata.PodRecord,
	seed int64,
	targetRho, nodeShrinkRatio float64,
) ([]definition.Event, Summary, error) {
	if math.IsNaN(nodeShrinkRatio) || nodeShrinkRatio < 0 || nodeShrinkRatio > 1 {
		return nil, Summary{}, fmt.Errorf("scenario: nodeShrinkRatio must be between 0 and 1, got %v", nodeShrinkRatio)
	}
	if math.IsNaN(targetRho) || targetRho <= 0 {
		return nil, Summary{}, fmt.Errorf("scenario: targetRho must be positive, got %v", targetRho)
	}

	rng := rand.New(rand.NewSource(seed))

	selectedNodes, shapes := shrinkNodesByShape(nodeRecords, nodeShrinkRatio, rng)

	var eligible []clusterdata.PodRecord
	for _, p := range allPods {
		if strings.EqualFold(p.Phase, "Pending") {
			continue
		}
		eligible = append(eligible, p)
	}
	used := clusterdata.MixPods(eligible, rng)

	if err := checkPodsFitSomeNode(used, selectedNodes); err != nil {
		return nil, Summary{}, err
	}

	failedCount := 0
	for _, p := range used {
		if strings.EqualFold(p.Phase, "Failed") {
			failedCount++
		}
	}

	capacity := nodeCapacityTotals(selectedNodes)
	periodStart, periodEnd := submissionPeriodBounds(used)
	periodBeforeScaling := float64(periodEnd - periodStart)
	if len(used) > 0 && periodBeforeScaling <= 0 {
		return nil, Summary{}, fmt.Errorf("scenario: submission period is zero; every used pod shares the same creation_time, so rho cannot be computed")
	}
	if len(used) > 0 && capacity.cpuMilli <= 0 && capacity.memoryMiB <= 0 && capacity.gpu <= 0 {
		return nil, Summary{}, fmt.Errorf("scenario: no node has any capacity; rho cannot be computed")
	}

	var multiplier float64
	var rhoBeforeScaling, rhoAfterScaling ResourceRho
	if len(used) > 0 {
		demandBeforeScaling := demandAtMultiplier(used, periodStart, periodBeforeScaling, 1.0)
		rhoBeforeScaling = rhoPerResource(demandBeforeScaling, capacity, periodBeforeScaling)
		if rhoBeforeScaling.Max() <= 0 {
			return nil, Summary{}, fmt.Errorf("scenario: rho is zero; the used pods request nothing or overlap the submission period for no time, so the submission intervals cannot be scaled to the target rho")
		}

		var err error
		multiplier, err = findMultiplier(used, capacity, periodStart, periodBeforeScaling, targetRho)
		if err != nil {
			return nil, Summary{}, err
		}
		demandAfterScaling := demandAtMultiplier(used, periodStart, periodBeforeScaling, multiplier)
		rhoAfterScaling = rhoPerResource(demandAfterScaling, capacity, periodBeforeScaling*multiplier)
	}

	selectedCoreNodes := make([]*corev1.Node, 0, len(selectedNodes))
	for _, n := range selectedNodes {
		selectedCoreNodes = append(selectedCoreNodes, buildNode(n))
	}

	events := make([]definition.Event, 0, len(selectedCoreNodes)*2+len(used))
	events = append(events, nodeCreateEvents(selectedCoreNodes)...)
	events = append(events, podEvents(used, multiplier)...)
	events = append(events, nodeDeleteEvents(selectedCoreNodes)...)

	summary := Summary{
		SelectedNodeCount:       len(selectedNodes),
		NodeShapes:              shapes,
		UsedPodCount:            len(used),
		ExcludedPendingPodCount: len(allPods) - len(eligible),
		FailedPodCount:          failedCount,
		Multiplier:              multiplier,
		// Multiplying by multiplier before converting to a Duration (rather
		// than converting periodBeforeScaling to a Duration first and then
		// multiplying) keeps sub-second precision: time.Duration(x) floors
		// x, so flooring whole seconds first can lose up to a full second
		// once multiplier makes the scaled period fractional, the same
		// reason podEvents scales before converting.
		SubmissionPeriod: time.Duration(periodBeforeScaling * multiplier * float64(time.Second)),
		RhoBeforeScaling: rhoBeforeScaling,
		RhoAfterScaling:  rhoAfterScaling,
	}

	return events, summary, nil
}

// shrinkNodesByShape groups nodes by shape (nodeShapeKey) and keeps
// round(len(shape)*nodeShrinkRatio) of each shape, chosen by rng, with
// every shape keeping at least one node. Shapes are visited in a fixed order (sorted by key) so
// that, for a given seed, which nodes are kept does not depend on the CSV's
// row order.
func shrinkNodesByShape(nodes []clusterdata.NodeRecord, nodeShrinkRatio float64, rng *rand.Rand) ([]clusterdata.NodeRecord, []NodeShapeSummary) {
	byShape := map[nodeShapeKey][]clusterdata.NodeRecord{}
	for _, n := range nodes {
		key := nodeShapeKey{gpuCount: n.GPUCount, model: n.Model, cpuMilli: n.CPUMilli, memoryMiB: n.MemoryMiB}
		byShape[key] = append(byShape[key], n)
	}

	keys := make([]nodeShapeKey, 0, len(byShape))
	for k := range byShape {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.gpuCount != b.gpuCount {
			return a.gpuCount < b.gpuCount
		}
		if a.model != b.model {
			return a.model < b.model
		}
		if a.cpuMilli != b.cpuMilli {
			return a.cpuMilli < b.cpuMilli
		}
		return a.memoryMiB < b.memoryMiB
	})

	var selected []clusterdata.NodeRecord
	shapes := make([]NodeShapeSummary, 0, len(keys))
	for _, key := range keys {
		shapeNodes := byShape[key]
		keepCount := int(math.Round(float64(len(shapeNodes)) * nodeShrinkRatio))
		if keepCount < 1 {
			keepCount = 1
		}
		if keepCount > len(shapeNodes) {
			keepCount = len(shapeNodes)
		}

		perm := rng.Perm(len(shapeNodes))
		for _, i := range perm[:keepCount] {
			selected = append(selected, shapeNodes[i])
		}

		shapes = append(shapes, NodeShapeSummary{
			GPUCount:  key.gpuCount,
			Model:     key.model,
			CPUMilli:  key.cpuMilli,
			MemoryMiB: key.memoryMiB,
			Count:     keepCount,
		})
	}

	return selected, shapes
}

// checkPodsFitSomeNode returns an error naming the first pod whose request
// (CPU, memory, GPU count) exceeds every node in nodes. It is a defensive
// check: with every shape keeping at least one node it should not normally
// trigger, but if it went unchecked the pod would stay pending for the rest
// of the run and evaluator would fail at the scenario's finish event instead
// of while the input is built.
func checkPodsFitSomeNode(pods []clusterdata.PodRecord, nodes []clusterdata.NodeRecord) error {
	for _, p := range pods {
		fits := false
		for _, n := range nodes {
			if p.CPUMilli <= n.CPUMilli && p.MemoryMiB <= n.MemoryMiB && p.GPUCount <= n.GPUCount {
				fits = true
				break
			}
		}
		if !fits {
			return fmt.Errorf("scenario: pod %s requests more than any node in the shrunk cluster provides (cpu=%dm, memory=%dMi, gpu=%d)", p.Name, p.CPUMilli, p.MemoryMiB, p.GPUCount)
		}
	}
	return nil
}

// resourceTotals holds a quantity (a demand or a capacity) for each of the
// three resources rho is computed over. gpu is in units of whole GPUs
// (fractional for demand, since the GPU share request is used
// uncapped; whole-number for node capacity, since a node has an
// integer GPU count).
type resourceTotals struct {
	cpuMilli  float64
	memoryMiB float64
	gpu       float64
}

// submissionPeriodBounds is the earliest and latest creation_time among
// pods, the observation window rho's definition A measures each pod's
// overlap against.
func submissionPeriodBounds(pods []clusterdata.PodRecord) (start, end int64) {
	if len(pods) == 0 {
		return 0, 0
	}
	start, end = pods[0].CreationTime, pods[0].CreationTime
	for _, p := range pods[1:] {
		if p.CreationTime < start {
			start = p.CreationTime
		}
		if p.CreationTime > end {
			end = p.CreationTime
		}
	}
	return start, end
}

// demandAtMultiplier sums, for each resource, the request times the
// overlap between a pod's run (from its creation_time, scaled by
// multiplier the same way podEvents scales submission
// gaps, to creation_time+duration) and the submission period [periodStart,
// periodStart+periodBeforeScaling*multiplier) (rho's definition: demand
// weighted by overlap with the submission period). A pod's distance from
// periodStart (its creation_time minus periodStart) scales by multiplier the same way its submission gap to the
// previous pod does, so its scaled position is periodStart +
// (creation_time-periodStart)*multiplier; the period's end scales the same
// way. Writing gap = periodBeforeScaling - (creation_time-periodStart) (how
// far, in unscaled seconds, the pod's creation_time is from the
// unscaled period's end), the scaled overlap is gap*multiplier, clamped to
// [0, duration].
func demandAtMultiplier(pods []clusterdata.PodRecord, periodStart int64, periodBeforeScaling, multiplier float64) resourceTotals {
	var t resourceTotals
	for _, p := range pods {
		gap := periodBeforeScaling - float64(p.CreationTime-periodStart)
		duration := float64(p.DeletionTime - p.ScheduledTime)

		overlap := gap * multiplier
		if overlap < 0 {
			overlap = 0
		}
		if overlap > duration {
			overlap = duration
		}

		effectiveGPU := float64(p.GPUCount) * float64(p.GPUMilli) / 1000.0

		t.cpuMilli += float64(p.CPUMilli) * overlap
		t.memoryMiB += float64(p.MemoryMiB) * overlap
		t.gpu += effectiveGPU * overlap
	}
	return t
}

// nodeCapacityTotals sums the capacity of every node for each resource.
func nodeCapacityTotals(nodes []clusterdata.NodeRecord) resourceTotals {
	var t resourceTotals
	for _, n := range nodes {
		t.cpuMilli += float64(n.CPUMilli)
		t.memoryMiB += float64(n.MemoryMiB)
		t.gpu += float64(n.GPUCount)
	}
	return t
}

// rhoPerResource is each resource's ratio of demand to (capacity *
// periodSeconds): the load factor rho is computed over, before taking
// their maximum. A resource with no capacity across any node is left at 0
// rather than dividing by zero, the same way a resource nobody uses
// contributes 0 demand.
func rhoPerResource(demand, capacity resourceTotals, periodSeconds float64) ResourceRho {
	if periodSeconds <= 0 {
		return ResourceRho{}
	}
	var r ResourceRho
	if capacity.cpuMilli > 0 {
		r.CPUMilli = demand.cpuMilli / (capacity.cpuMilli * periodSeconds)
	}
	if capacity.memoryMiB > 0 {
		r.MemoryMiB = demand.memoryMiB / (capacity.memoryMiB * periodSeconds)
	}
	if capacity.gpu > 0 {
		r.GPU = demand.gpu / (capacity.gpu * periodSeconds)
	}
	return r
}

// rhoAtMultiplier is rho (the maximum of the three resources' ratios) after
// scaling submission gaps by multiplier.
func rhoAtMultiplier(pods []clusterdata.PodRecord, capacity resourceTotals, periodStart int64, periodBeforeScaling, multiplier float64) float64 {
	periodSeconds := periodBeforeScaling * multiplier
	if periodSeconds <= 0 {
		return 0
	}
	demand := demandAtMultiplier(pods, periodStart, periodBeforeScaling, multiplier)
	return rhoPerResource(demand, capacity, periodSeconds).Max()
}

// findMultiplier binary-searches for the multiplier that scales submission
// gaps so that rhoAtMultiplier equals targetRho. Definition A's overlap
// clamps a pod's demand contribution to its duration, so (unlike a formula
// without that clamp) rho is not simply proportional to 1/multiplier:
// shrinking the gaps compresses the period, but it cannot raise a pod's
// contribution past its own duration, so rho approaches a ceiling as
// multiplier shrinks towards 0 instead of growing without bound. This is
// the same ceiling that caps the full 1213-node cluster's GPU rho at 0.094
// no matter how far submission intervals are compressed; shrinking the
// cluster is what raises the ceiling enough to reach targetRho.
func findMultiplier(pods []clusterdata.PodRecord, capacity resourceTotals, periodStart int64, periodBeforeScaling, targetRho float64) (float64, error) {
	const (
		lowMultiplier = 1e-9
		maxHigh       = 1e18
		iterations    = 200
	)

	rhoAtLow := rhoAtMultiplier(pods, capacity, periodStart, periodBeforeScaling, lowMultiplier)
	if rhoAtLow < targetRho {
		return 0, fmt.Errorf("scenario: target rho %v is unreachable; even at the shortest reachable submission period, rho is only %v", targetRho, rhoAtLow)
	}

	low, high := lowMultiplier, 1.0
	for rhoAtMultiplier(pods, capacity, periodStart, periodBeforeScaling, high) > targetRho {
		high *= 2
		if high > maxHigh {
			return 0, fmt.Errorf("scenario: could not find a multiplier reaching target rho %v", targetRho)
		}
	}

	for i := 0; i < iterations; i++ {
		mid := (low + high) / 2
		if rhoAtMultiplier(pods, capacity, periodStart, periodBeforeScaling, mid) > targetRho {
			low = mid
		} else {
			high = mid
		}
	}

	return (low + high) / 2, nil
}

// podEvents builds the pod Create events in submission
// order. evaluator adds an event's interval to the clock before that event
// fires (internal/scenario/manager.go: nextRelativeTime += d.Interval()), so
// an event's interval is its own wait, not the wait until the next one. The
// first pod therefore gets interval 0, and every later pod gets the gap to
// its predecessor's creation_time, scaled by multiplier so the resulting
// rho matches targetRho.
func podEvents(pods []clusterdata.PodRecord, multiplier float64) []definition.Event {
	events := make([]definition.Event, 0, len(pods))
	for i, p := range pods {
		interval := time.Duration(0)
		if i > 0 {
			gapSeconds := float64(p.CreationTime - pods[i-1].CreationTime)
			interval = time.Duration(gapSeconds * multiplier * float64(time.Second))
		}
		events = append(events, definition.NewEvent(definition.EventTypeCreate, buildJob(p), interval))
	}
	return events
}

// nodeCreateEvents creates every node at the start of the input.
func nodeCreateEvents(nodes []*corev1.Node) []definition.Event {
	events := make([]definition.Event, 0, len(nodes))
	for _, node := range nodes {
		events = append(events, definition.NewEvent(definition.EventTypeCreate, node, clusterdata.DefaultInterval))
	}
	return events
}

// nodeDeleteEvents deletes all nodes after all pods have finished.
func nodeDeleteEvents(nodes []*corev1.Node) []definition.Event {
	events := make([]definition.Event, 0, len(nodes))
	for i, node := range nodes {
		interval := time.Duration(0)
		if i == 0 {
			interval = clusterdata.NodeDeletionDelay
		}
		events = append(events, definition.NewEvent(definition.EventTypeDelete, node, interval))
	}
	return events
}

// buildNode builds the corev1.Node for one selected openb node,
// representing its GPUs the way FGD's public implementation does: a GPU count
// and a GPU-milli capacity (gpuCount*1000, a whole node's GPUs are never
// shared), both as capacity/allocatable resources under the alibabacloud.com
// keys.
//
// The GPU count is also set as the alibabacloudGPUCountKey annotation, in
// addition to the capacity/allocatable entry above: evaluator only breaks a
// node's GPUs out into one "gpu-N" entry apiece when it finds this annotation
// (it reads the Node's annotations, not its capacity), and the FGD port
// records each Pod's GPU allocation keyed the same way. Without the
// annotation, the node's resource capacity would never register those keys,
// and every GPU allocation FGD places would be dropped as unregistered
// capacity.
func buildNode(n clusterdata.NodeRecord) *corev1.Node {
	node := clusterdata.NodeBase(n.Name, n.CPUMilli, n.MemoryMiB, n.Model)
	if n.GPUCount > 0 {
		node.Status.Capacity[corev1.ResourceName(alibabacloudGPUCountKey)] = resource.MustParse(fmt.Sprintf("%d", n.GPUCount))
		node.Status.Capacity[corev1.ResourceName(alibabacloudGPUMilliKey)] = resource.MustParse(fmt.Sprintf("%d", n.GPUCount*gpuMilliPerGPU))
		if node.Annotations == nil {
			node.Annotations = make(map[string]string, 1)
		}
		node.Annotations[alibabacloudGPUCountKey] = fmt.Sprintf("%d", n.GPUCount)
	}
	clusterdata.FinalizeNodeCapacity(node)
	return node
}

// gpuMilliPerGPU is the GPU-milli share of a whole GPU (FGD's public
// implementation treats 1000 as one full GPU).
const gpuMilliPerGPU = 1000

// buildJob builds the ReplicaSet for one used pod, representing
// its GPU request the way FGD's public implementation does: a gpu-milli share
// (the CSV's gpu_milli field, uncapped, not rounded up to a whole GPU) and a
// gpu-count, both as pod annotations under the alibabacloud.com keys.
//
// The two annotations are set only when the pod actually asks for a GPU
// (p.GPUMilli > 0), not unconditionally to "0" for a CPU-only pod: evaluator
// requires alibabacloud.com/gpu-milli, when present at all, to be between 1
// and 1000, and treats the annotation being present at bind time with no
// matching gpu-index annotation as an error (a GPU Pod that somehow reached
// bind without one), which a literal "0" would trigger for every CPU-only Pod,
// since nothing ever gives a Pod that asks for no GPU a gpu-index.
func buildJob(p clusterdata.PodRecord) *appsv1.ReplicaSet {
	executionDuration := time.Duration(p.DeletionTime-p.ScheduledTime) * time.Second
	job := clusterdata.JobBase("default-scheduler", p.Name, p.CPUMilli, p.MemoryMiB, p.GPUSpec, p.QoS, executionDuration)

	if p.GPUMilli > 0 {
		job.Spec.Template.Annotations[alibabacloudGPUMilliKey] = fmt.Sprintf("%d", p.GPUMilli)
		job.Spec.Template.Annotations[alibabacloudGPUCountKey] = fmt.Sprintf("%d", p.GPUCount)
	}

	if affinity := gpuSpecNodeAffinity(p.GPUSpec); affinity != nil {
		job.Spec.Template.Spec.Affinity = affinity
	}

	return job
}

// gpuSpecNodeAffinity turns a non-empty gpu_spec field (a "|"-separated list
// of GPU model names, e.g. "V100M16|V100M32") into a nodeAffinity that only
// allows scheduling onto nodes whose model label matches one of them. An
// empty gpu_spec means no constraint, so it returns nil.
func gpuSpecNodeAffinity(gpuSpec string) *corev1.Affinity {
	if gpuSpec == "" {
		return nil
	}
	modelLabelKey := fmt.Sprintf("%s/model", consts.UserID)
	return &corev1.Affinity{
		NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{
					{
						MatchExpressions: []corev1.NodeSelectorRequirement{
							{
								Key:      modelLabelKey,
								Operator: corev1.NodeSelectorOpIn,
								Values:   strings.Split(gpuSpec, "|"),
							},
						},
					},
				},
			},
		},
	}
}
