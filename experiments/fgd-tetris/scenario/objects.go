package scenario

import (
	"fmt"
	"strings"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/consts"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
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
		events = append(events, definition.NewEvent(definition.EventTypeCreate, buildJob(p), interval))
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

// buildNode builds the corev1.Node for one selected openb node. Its GPU count is the
// alibaba.CountKey annotation, the one place the Alibaba adapter (and so the evaluator,
// FGD and Tetris) reads it from; each GPU is a whole one, never shared out of the
// node's other capacity.
func buildNode(n clusterdata.NodeRecord) *corev1.Node {
	node := clusterdata.NodeBase(n.Name, n.CPUMilli, n.MemoryMiB, n.Model)
	if n.GPUCount > 0 {
		if node.Annotations == nil {
			node.Annotations = make(map[string]string, 1)
		}
		node.Annotations[alibaba.CountKey] = fmt.Sprintf("%d", n.GPUCount)
	}
	clusterdata.FinalizeNodeCapacity(node)
	return node
}

// buildJob builds the ReplicaSet for one used pod, representing its GPU request the
// way the Alibaba adapter reads it: a gpu-milli share (the CSV's gpu_milli field,
// uncapped, not rounded up to a whole GPU) and a gpu-count, both as pod annotations.
//
// The two annotations are set only when the pod actually asks for a GPU
// (p.GPUMilli > 0), not unconditionally to "0" for a CPU-only pod: the adapter requires
// the share, when present at all, to be between 1 and 1000, and treats a Pod that asks
// for a GPU and reaches bind without a gpu-index annotation as an error.
func buildJob(p clusterdata.PodRecord) *appsv1.ReplicaSet {
	executionDuration := time.Duration(p.DeletionTime-p.ScheduledTime) * time.Second
	job := clusterdata.JobBase("default-scheduler", p.Name, p.CPUMilli, p.MemoryMiB, p.GPUSpec, p.QoS, executionDuration)

	if p.GPUMilli > 0 {
		job.Spec.Template.Annotations[alibaba.MilliKey] = fmt.Sprintf("%d", p.GPUMilli)
		job.Spec.Template.Annotations[alibaba.CountKey] = fmt.Sprintf("%d", p.GPUCount)
	}

	if affinity := gpuSpecNodeAffinity(p.GPUSpec); affinity != nil {
		job.Spec.Template.Spec.Affinity = affinity
	}

	return job
}

// gpuSpecNodeAffinity turns a non-empty gpu_spec field (a "|"-separated list
// of GPU model names, e.g. "V100M16|V100M32") into a nodeAffinity that only
// allows scheduling onto nodes whose model label matches one of them. An
// empty gpu_spec means no constraint, so it returns nil.
func gpuSpecNodeAffinity(gpuSpec string) *corev1.Affinity {
	if gpuSpec == "" {
		return nil
	}
	modelLabelKey := fmt.Sprintf("%s/model", consts.UserID)
	return &corev1.Affinity{
		NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{
					{
						MatchExpressions: []corev1.NodeSelectorRequirement{
							{
								Key:      modelLabelKey,
								Operator: corev1.NodeSelectorOpIn,
								Values:   strings.Split(gpuSpec, "|"),
							},
						},
					},
				},
			},
		},
	}
}
