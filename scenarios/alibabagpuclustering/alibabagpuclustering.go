// Package alibabagpuclustering is GpuClustering: it puts a Pod that asks for GPUs on a node
// that already holds GPU Pods of the same kind, so that the nodes hold one kind each. A
// Pod's kind is a share of one GPU, or a number of whole GPUs. A node whose GPU Pods are
// all of the Pod's kind scores 75, a node that holds the Pod's kind and another 50, a node
// with no GPU Pod 25 and a node that holds only other kinds 0, plus up to 25 for the share of
// GPUs in use (counted against 8 GPUs whatever the node has). A Pod that asks for no GPU scores 0 on every node. It chooses the
// GPUs of a shared-GPU Pod like the public FGD implementation's -gpusel best does. It is
// the score of the public implementation run with -GpuClustering.
//
// It reads GPUs from Alibaba's annotations, so it only runs an input in Alibaba's shape,
// and is not one of the schedulers every experiment can choose from.
package alibabagpuclustering

import (
	"fmt"

	"k8s.io/kubernetes/pkg/scheduler"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/tiebreak"
)

// Profile and Name are how a record's header names GpuClustering and how an experiment
// chooses it.
const (
	Profile = "GpuClustering"
	Name    = "gpuclustering"

	scoreName = "GpuClusteringScore"
)

// SchedulerOptions returns the registry and scheduler.Options that run GpuClustering under
// kube-scheduler on schedulerName, breaking ties of the score by rule.
func SchedulerOptions(schedulerName string, rule tiebreak.Rule) (frameworkruntime.Registry, []scheduler.Option, error) {
	return fgd.ScorerSchedulerOptions(schedulerName, mostFreeGPUs, fgd.NodeScorer{Name: scoreName, Score: score}, rule)
}

func mostFreeGPUs(node fragmentation.NodeState, req fragmentation.Request) ([]int, error) {
	var chosen []int
	for len(chosen) < req.GPUCount {
		best := -1
		for i, free := range node.GPUFreeMilli {
			if free < req.MilliGPU || contains(chosen, i) {
				continue
			}
			if best < 0 || free > node.GPUFreeMilli[best] {
				best = i
			}
		}
		if best < 0 {
			return nil, fmt.Errorf("alibabagpuclustering: %w", fgd.ErrDoesNotFit)
		}
		chosen = append(chosen, best)
	}
	return chosen, nil
}

func contains(indexes []int, i int) bool {
	for _, j := range indexes {
		if j == i {
			return true
		}
	}
	return false
}

const (
	gpuCapacityMilli = 1000
	maxSpecGPUMilli  = 8000
	maxScore         = 100
	noGPUPodScore    = maxScore / 4
	mixedTagScore    = maxScore * 2 / 4
	onlyOwnTagScore  = maxScore * 3 / 4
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

	own, err := tag(req)
	if err != nil {
		return 0, err
	}
	tags := make(map[string]bool)
	for _, pod := range node.GPUPods {
		podTag, err := tag(pod)
		if err != nil {
			return 0, err
		}
		tags[podTag] = true
	}
	if tags[own] {
		if len(tags) == 1 {
			return bonus + onlyOwnTagScore, nil
		}
		return bonus + mixedTagScore, nil
	}
	if len(tags) == 0 {
		return bonus + noGPUPodScore, nil
	}
	return bonus, nil
}

func tag(req fragmentation.Request) (string, error) {
	switch {
	case req.GPUCount == 1 && req.MilliGPU < gpuCapacityMilli:
		return "share-gpu", nil
	case req.GPUCount >= 1 && req.MilliGPU == gpuCapacityMilli:
		return fmt.Sprintf("%d-gpu", req.GPUCount), nil
	}
	return "", fmt.Errorf("alibabagpuclustering: a Pod that asks for %d GPUs of %d milli each has no tag", req.GPUCount, req.MilliGPU)
}
