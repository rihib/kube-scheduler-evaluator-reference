// Package alibabagpuclustering is GpuClustering, the score of the public FGD
// implementation run with -GpuClustering.
package alibabagpuclustering

import "github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"

func score(node fragmentation.NodeState, req fragmentation.Request) (int64, error) {
	return 0, nil
}
