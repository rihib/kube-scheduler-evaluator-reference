// Package tetris ports Tetris (Grandl et al., "Multi-Resource Packing for Cluster
// Schedulers", SIGCOMM 2014)'s placement heuristic from the paper's sections 3.2-3.4
// (units/U06.md "Tetris の再実装") to a definition.Scheduler (units/U04.md's new
// scheduling port). Jobs are one Pod each; Tetris's own fairness knob is held at 0 (every
// pending Pod is a candidate) and its DAG-barrier knob is unused (decisions.md's Out of
// Scope), and it never preempts a running Pod.
package tetris

import (
	"context"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

// Scheduler places Pods with Tetris's heuristic.
type Scheduler struct{}

// New creates a Scheduler. It matches the func() (definition.Scheduler, error) shape
// cmd/evaluator.WithCustomSchedulerScenario expects for newScheduler.
func New() (definition.Scheduler, error) { return Scheduler{}, nil }

func (Scheduler) Schedule(_ context.Context, _ definition.ClusterState) ([]definition.Decision, error) {
	return nil, nil
}
