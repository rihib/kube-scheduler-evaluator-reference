package alibabagpupacking

import "github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"

const (
	gpuCapacityMilli = 1000

	allIdleNodeCeiling = 33
)

func score(node fragmentation.NodeState, req fragmentation.Request) (int64, error) {
	return allIdleNodeCeiling - int64(len(node.GPUFreeMilli)), nil
}
