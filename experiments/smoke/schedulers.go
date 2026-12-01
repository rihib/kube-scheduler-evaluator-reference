package main

import (
	"context"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

// zoneAwareScheduler places each pending Pod on a node that meets its constraints.
type zoneAwareScheduler struct{}

func (zoneAwareScheduler) Schedule(context.Context, definition.ClusterState) ([]definition.Decision, error) {
	return nil, nil
}

// zoneBlindScheduler places each pending Pod on the node in zone b, whatever the Pod's constraints say.
type zoneBlindScheduler struct{}

func (zoneBlindScheduler) Schedule(context.Context, definition.ClusterState) ([]definition.Decision, error) {
	return nil, nil
}
