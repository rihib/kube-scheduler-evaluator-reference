package scenario

import (
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
)

// podEvents builds the pod Create events in submission
// order. evaluator adds an event's interval to the clock before that event
// fires (internal/scenario/manager.go: nextRelativeTime += d.Interval()), so
// an event's interval is its own wait, not the wait until the next one. The
// first pod therefore gets interval 0, and every later pod gets the gap to
// its predecessor's creation_time, scaled by multiplier so the resulting
// rho matches targetRho.
func podEvents(pods []clusterdata.PodRecord, multiplier float64) []definition.Event {
	events := make([]definition.Event, 0, len(pods))
	for i, p := range pods {
		interval := time.Duration(0)
		if i > 0 {
			gapSeconds := float64(p.CreationTime - pods[i-1].CreationTime)
			interval = time.Duration(gapSeconds * multiplier * float64(time.Second))
		}
		events = append(events, definition.NewEvent(definition.EventTypeCreate, alibaba.NewReplicaSet(p, 1), interval))
	}
	return events
}

// nodeCreateEvents creates every node at the start of the input.
func nodeCreateEvents(nodes []*corev1.Node) []definition.Event {
	events := make([]definition.Event, 0, len(nodes))
	for _, node := range nodes {
		events = append(events, definition.NewEvent(definition.EventTypeCreate, node, clusterdata.DefaultInterval))
	}
	return events
}
