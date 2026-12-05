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

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
)

type nodeShapeKey struct {
	gpuCount  int64
	model     string
	cpuMilli  int64
	memoryMiB int64
}

// NodeShapeSummary is how many openb nodes of one shape (GPU count, GPU
// model, CPU, memory) ended up in the shrunk cluster.
type NodeShapeSummary struct {
	GPUCount  int64
	Model     string
	CPUMilli  int64
	MemoryMiB int64
	Count     int
}

// Summary describes how the openb trace was turned into one input: which nodes it kept out of the shrunk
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
// the trace's GPU nodes and its non-Pending pods, composed by compose.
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
	return compose(gpuNodes(nodes), pods, seed, targetRho, nodeShrinkRatio)
}

func gpuNodes(nodes []clusterdata.NodeRecord) []clusterdata.NodeRecord {
	var kept []clusterdata.NodeRecord
	for _, n := range nodes {
		if n.GPUCount > 0 {
			kept = append(kept, n)
		}
	}
	return kept
}

func compose(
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
		selectedCoreNodes = append(selectedCoreNodes, alibaba.NewNode(n))
	}

	events := make([]definition.Event, 0, len(selectedCoreNodes)*2+len(used))
	events = append(events, nodeCreateEvents(selectedCoreNodes)...)
	events = append(events, podEvents(used, multiplier)...)
	events = append(events, clusterdata.NodeDeleteEvents(selectedCoreNodes)...)

	summary := Summary{
		SelectedNodeCount:       len(selectedNodes),
		NodeShapes:              shapes,
		UsedPodCount:            len(used),
		ExcludedPendingPodCount: len(allPods) - len(eligible),
		FailedPodCount:          failedCount,
		Multiplier:              multiplier,
		SubmissionPeriod:        time.Duration(periodBeforeScaling * multiplier * float64(time.Second)),
		RhoBeforeScaling:        rhoBeforeScaling,
		RhoAfterScaling:         rhoAfterScaling,
	}

	return events, summary, nil
}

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
