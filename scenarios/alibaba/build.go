package alibaba

import (
	"fmt"
	"strings"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/consts"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
)

// NewNode builds the corev1.Node for one openb node row. Its GPU count is the CountKey
// annotation, the one place this adapter reads it from; each GPU is a whole one, never
// shared out of the node's other capacity.
func NewNode(n clusterdata.NodeRecord) *corev1.Node {
	node := clusterdata.NodeBase(n.Name, n.CPUMilli, n.MemoryMiB, n.Model)
	if n.GPUCount > 0 {
		if node.Annotations == nil {
			node.Annotations = make(map[string]string, 1)
		}
		node.Annotations[CountKey] = fmt.Sprintf("%d", n.GPUCount)
	}
	setNodeModel(node, n.Model)
	clusterdata.FinalizeNodeCapacity(node)
	return node
}

func setNodeModel(node *corev1.Node, model string) {
	if model == "" {
		return
	}
	node.Labels[ModelKey] = model
}

func setPodModel(job *appsv1.ReplicaSet, gpuSpec string) {
	if gpuSpec == "" {
		return
	}
	job.Spec.Template.Annotations[ModelKey] = gpuSpec
}

// NewReplicaSet builds the ReplicaSet for one openb pod row, representing its GPU request the
// way this adapter reads it: a MilliKey share (the CSV's gpu_milli field, uncapped, not
// rounded up to a whole GPU) and a CountKey count, both as pod annotations.
//
// The two annotations are set only when the pod actually asks for a GPU
// (p.GPUMilli > 0), not unconditionally to "0" for a CPU-only pod: the adapter requires
// the share, when present at all, to be between 1 and 1000, and treats a Pod that asks
// for a GPU and reaches bind without an IndexKey annotation as an error.
func NewReplicaSet(p clusterdata.PodRecord, durationMultiplier float64) *appsv1.ReplicaSet {
	traceSeconds := float64(p.DeletionTime - p.ScheduledTime)
	executionDuration := time.Duration(traceSeconds * durationMultiplier * float64(time.Second))
	job := clusterdata.JobBase("default-scheduler", p.Name, p.CPUMilli, p.MemoryMiB, p.GPUSpec, p.QoS, executionDuration)

	if p.GPUMilli > 0 {
		job.Spec.Template.Annotations[MilliKey] = fmt.Sprintf("%d", p.GPUMilli)
		job.Spec.Template.Annotations[CountKey] = fmt.Sprintf("%d", p.GPUCount)
	}

	setPodModel(job, p.GPUSpec)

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
