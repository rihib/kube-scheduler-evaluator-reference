// Package alibabagpuclustering is GpuClustering: it puts a Pod that asks for GPUs on a node
// that already holds GPU Pods of the same kind, so that the nodes hold one kind each. A
// Pod's kind is a share of one GPU, or a number of whole GPUs. A node whose GPU Pods are
// all of the Pod's kind scores 75, a node that holds the Pod's kind and another 50, a node
// with no GPU Pod 25 and a node that holds only other kinds 0, plus up to 25 for the share
// of GPUs in use (counted against 8 GPUs whatever the node has). A Pod that asks for no GPU
// scores 0 on every node. It chooses the GPUs of a shared-GPU Pod like the public FGD
// implementation's -gpusel best does. It is the score of the public implementation run with
// -GpuClustering.
//
// It reads GPUs from Alibaba's annotations, so it only runs an input in Alibaba's shape,
// and is not one of the schedulers every experiment can choose from.
package alibabagpuclustering

import (
	"fmt"

	"k8s.io/kubernetes/pkg/scheduler"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/tiebreak"
)

// Profile and Name are how a record's header names GpuClustering and how an experiment
// chooses it; the one with RandomTieBreak is GpuClustering that breaks ties at random.
const (
	Profile = "GpuClustering"
	Name    = "gpuclustering"

	ProfileRandomTieBreak = "GpuClusteringRandomTieBreak"
	NameRandomTieBreak    = "gpuclustering-random-tie-break"

	scoreName = "GpuClusteringScore"
)

// SchedulerOptions returns the registry and scheduler.Options that run GpuClustering under
// kube-scheduler on schedulerName, breaking ties of the score by rule.
func SchedulerOptions(schedulerName string, rule tiebreak.Rule) (frameworkruntime.Registry, []scheduler.Option, error) {
	return fgd.ScorerSchedulerOptions(schedulerName, fgd.LeastFreeGPUs, fgd.NodeScorer{Name: scoreName, Score: score}, rule)
}

const (
	maxSpecGPUMilli  = 8000
	maxScore         = 100
	noKindScore      = maxScore / 4
	mixedKindsScore  = maxScore * 2 / 4
	onlyOwnKindScore = maxScore * 3 / 4
)

func score(node fragmentation.NodeState, req fragmentation.Request) (int64, error) {
	if req.GPUCount == 0 {
		return 0, nil
	}
	var left int64
	for _, free := range node.GPUFreeMilli {
		left += free
	}
	bonus := maxScore / 4 * (maxSpecGPUMilli - left) / maxSpecGPUMilli

	own, err := kindOf(req)
	if err != nil {
		return 0, err
	}
	kinds := make(map[string]bool)
	for _, pod := range node.GPUPods {
		podKind, err := kindOf(pod)
		if err != nil {
			return 0, err
		}
		kinds[podKind] = true
	}
	if kinds[own] {
		if len(kinds) == 1 {
			return bonus + onlyOwnKindScore, nil
		}
		return bonus + mixedKindsScore, nil
	}
	if len(kinds) == 0 {
		return bonus + noKindScore, nil
	}
	return bonus, nil
}

func kindOf(req fragmentation.Request) (string, error) {
	switch {
	case req.GPUCount == 1 && req.MilliGPU < alibaba.GPUMilli:
		return "share-gpu", nil
	case req.GPUCount >= 1 && req.MilliGPU == alibaba.GPUMilli:
		return fmt.Sprintf("%d-gpu", req.GPUCount), nil
	}
	return "", fmt.Errorf("alibabagpuclustering: a Pod that asks for %d GPUs of %d milli each has no kind", req.GPUCount, req.MilliGPU)
}
