package fgd

import "errors"

// ErrDoesNotFit is the error ScoreAndGPUIndexes returns when req does not fit on node:
// TODO.
var ErrDoesNotFit = errors.New("fgd: the request does not fit on the node")

// ScoreAndGPUIndexes computes FGD's score for placing req on node, and which of
// node's GPUs it would be placed at (public FGD implementation's
// calculateGpuShareFragExtendScore, pkg/simulator/plugin/fgd_score.go): TODO.
func ScoreAndGPUIndexes(node NodeState, req Request, dist Distribution) (score int64, gpuIndexes []int, err error) {
	return 0, nil, nil
}
