package alibabagpupacking

import "github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"

func score(node fragmentation.NodeState, req fragmentation.Request) (int64, error) {
	return 0, nil
}
