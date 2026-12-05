package main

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

const name = "example"

var (
	schedulerName = "default-scheduler"
	interval      = time.Second

	numNode      = 3
	nodeMilliCPU = 8000
	nodeMemGi    = 32
	nodeGPU      = 8

	numPod      = 5
	podMilliCPU = 500
	podMemMi    = 128
	podGPU      = 4

	numJob    = 5
	execution = 1 * time.Hour
)

func scenarioEvents() []definition.Event {
	var events []definition.Event
	for range numNode {
		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: fmt.Sprintf("node-%s-", name),
			},
			Status: corev1.NodeStatus{
				Capacity: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%dm", nodeMilliCPU)),
					corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dGi", nodeMemGi)),
					corev1.ResourcePods:   resource.MustParse("110"),
					"nvidia.com/gpu":      resource.MustParse(fmt.Sprintf("%d", nodeGPU)),
				},
				Allocatable: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%dm", nodeMilliCPU)),
					corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dGi", nodeMemGi)),
					corev1.ResourcePods:   resource.MustParse("110"),
					"nvidia.com/gpu":      resource.MustParse(fmt.Sprintf("%d", nodeGPU)),
				},
			},
		}
		node.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Node")) // NOTE: GVK should be explicitly set for logging
		event := definition.NewEvent(
			definition.EventTypeCreate,
			node,
			interval,
		)
		events = append(events, event)
	}

	for range numPod {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: fmt.Sprintf("pod-%s-", name),
				Namespace:    "default",
				Annotations: map[string]string{
					definition.ExecutionDurationAnnotationKey(consts.UserID): execution.String(),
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
								corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%dm", podMilliCPU)),
								corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dMi", podMemMi)),
								"nvidia.com/gpu":      resource.MustParse(fmt.Sprintf("%d", podGPU)),
							},
							Limits: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%dm", podMilliCPU)),
								corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dMi", podMemMi)),
								"nvidia.com/gpu":      resource.MustParse(fmt.Sprintf("%d", podGPU)),
							},
						},
					},
				},
			},
		}
		pod.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Pod"))
		event := definition.NewEvent(
			definition.EventTypeCreate,
			pod,
			interval,
		)
		events = append(events, event)
	}

	// NOTE: Jobs are immediately marked as Completed by kwok, so use ReplicaSet instead.
	// Preempted Pods are recreated by the ReplicaSet.
	for range numJob {
		podLabels := map[string]string{"app": "example-app"}
		job := &appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: fmt.Sprintf("job-%s-", name),
				Namespace:    "default",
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
							definition.ExecutionDurationAnnotationKey(consts.UserID): execution.String(),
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
										corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%dm", podMilliCPU)),
										corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dMi", podMemMi)),
										"nvidia.com/gpu":      resource.MustParse(fmt.Sprintf("%d", podGPU)),
									},
									Limits: corev1.ResourceList{
										corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%dm", podMilliCPU)),
										corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dMi", podMemMi)),
										"nvidia.com/gpu":      resource.MustParse(fmt.Sprintf("%d", podGPU)),
									},
								},
							},
						},
					},
				},
			},
		}
		job.SetGroupVersionKind(appsv1.SchemeGroupVersion.WithKind("ReplicaSet"))
		event := definition.NewEvent(
			definition.EventTypeCreate,
			job,
			interval,
		)
		events = append(events, event)
	}
	return events
}
