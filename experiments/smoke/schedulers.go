package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

// zoneAwareScheduler places each pending Pod on the first node that meets its
// constraints, and leaves a Pod no node suits pending.
type zoneAwareScheduler struct{}

func (zoneAwareScheduler) Schedule(_ context.Context, s definition.ClusterState) ([]definition.Decision, error) {
	var decisions []definition.Decision
	for _, pod := range s.Pending {
		for _, n := range s.Nodes {
			bind := definition.Bind{Pod: pod.Key, Node: n.Name}
			after, err := definition.Apply(s, bind)
			if err != nil {
				if errors.Is(err, definition.ErrDoesNotFit) {
					continue
				}
				return nil, fmt.Errorf("smoke: zone-aware: %w", err)
			}
			s = after
			decisions = append(decisions, bind)
			break
		}
	}
	return decisions, nil
}

// zoneBlindScheduler places each pending Pod on the node in zone b, whatever the Pod's
// constraints say. It is the scheduler whose decisions the evaluator must refuse.
type zoneBlindScheduler struct{}

func (zoneBlindScheduler) Schedule(_ context.Context, s definition.ClusterState) ([]definition.Decision, error) {
	var decisions []definition.Decision
	for _, pod := range s.Pending {
		for _, n := range s.Nodes {
			if n.Labels["zone"] == "b" {
				decisions = append(decisions, definition.Bind{Pod: pod.Key, Node: n.Name})
				break
			}
		}
	}
	return decisions, nil
}
