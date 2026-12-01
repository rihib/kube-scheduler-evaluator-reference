package clusterdata

import (
	"fmt"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/consts"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

// NodeBase builds the parts of a Node common to every GPU representation:
// its name, CPU/memory/pods capacity, the model label, and the GVK. Callers
// add their own GPU capacity entries to node.Status.Capacity and then call
// FinalizeNodeCapacity to copy the finished Capacity into Allocatable.
func NodeBase(name string, cpuMilli, memoryMiB int64, model string) *corev1.Node {
	capacity := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%dm", cpuMilli)),
		corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dMi", memoryMiB)),
		corev1.ResourcePods:   resource.MustParse("110"),
	}

	modelLabelKey := fmt.Sprintf("%s/model", consts.UserID)
	labels := map[string]string{}
	if model != "" {
		labels[modelLabelKey] = model
	}

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   name,
			Labels: labels,
		},
		Status: corev1.NodeStatus{
			Capacity: capacity,
		},
	}
	node.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Node"))
	return node
}

// FinalizeNodeCapacity copies node.Status.Capacity (after a caller of
// NodeBase has added its own GPU capacity entries) into
// node.Status.Allocatable.
func FinalizeNodeCapacity(node *corev1.Node) {
	allocatable := make(corev1.ResourceList, len(node.Status.Capacity))
	for name, qty := range node.Status.Capacity {
		allocatable[name] = qty
	}
	node.Status.Allocatable = allocatable
}

// NodeDeleteEvents deletes all nodes after all pods have finished: only the
// first deletion waits (NodeDeletionDelay), so they all fire together at the end.
func NodeDeleteEvents(nodes []*corev1.Node) []definition.Event {
	events := make([]definition.Event, 0, len(nodes))
	for i, node := range nodes {
		interval := time.Duration(0)
		if i == 0 {
			interval = NodeDeletionDelay
		}
		events = append(events, definition.NewEvent(definition.EventTypeDelete, node, interval))
	}
	return events
}

// JobBase builds the ReplicaSet parts common to every GPU representation:
// ObjectMeta, Selector/Replicas, the deadline/execution-duration/qos/gpu-spec
// annotations, the scheduler name, and the container's cpu/memory
// Requests/Limits. Callers add their own GPU representation and any
// nodeAffinity.
func JobBase(
	schedulerName, podName string,
	cpuMilli, memoryMiB int64,
	gpuSpec, qos string,
	executionDuration time.Duration,
) *appsv1.ReplicaSet {
	podLabels := map[string]string{"app": "example-app"}
	deadline := executionDuration * 2
	gpuSpecAnnotationKey := fmt.Sprintf("%s/gpu-spec", consts.UserID)
	qosAnnotationKey := fmt.Sprintf("%s/qos", consts.UserID)

	job := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: "default",
			Annotations: map[string]string{
				definition.DeadlineDurationAnnotationKey(consts.UserID): deadline.String(),
			},
		},
		Spec: appsv1.ReplicaSetSpec{
			Replicas: ptr.To[int32](1),
			Selector: &metav1.LabelSelector{
				MatchLabels: podLabels,
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: podLabels,
					Annotations: map[string]string{
						definition.ExecutionDurationAnnotationKey(consts.UserID): executionDuration.String(),
						gpuSpecAnnotationKey: gpuSpec,
						qosAnnotationKey:     qos,
					},
				},
				Spec: corev1.PodSpec{
					SchedulerName: schedulerName,
					Containers: []corev1.Container{
						{
							Name:  "example-job",
							Image: "registry.example.com/example-job:1.0",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%dm", cpuMilli)),
									corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dMi", memoryMiB)),
								},
								Limits: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%dm", cpuMilli)),
									corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dMi", memoryMiB)),
								},
							},
						},
					},
				},
			},
		},
	}
	job.SetGroupVersionKind(appsv1.SchemeGroupVersion.WithKind("ReplicaSet"))
	return job
}
