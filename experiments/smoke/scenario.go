package main

import (
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/consts"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

const name = "smoke"

const jobOwnerUID = "smoke-job-uid"

const taskDuration = time.Minute

const serviceLifetime = 100 * time.Second

func serviceEvents() []definition.Event {
	service := replicaSet("service")
	return []definition.Event{
		definition.NewEvent(definition.EventTypeCreate, node(), 0),
		definition.NewEvent(definition.EventTypeCreate, service, 0),
		definition.NewEvent(definition.EventTypeDelete, service.DeepCopy(), serviceLifetime),
	}
}

func unfinishedServiceEvents() []definition.Event {
	return []definition.Event{
		definition.NewEvent(definition.EventTypeCreate, node(), 0),
		definition.NewEvent(definition.EventTypeCreate, replicaSet("service"), 0),
	}
}

func jobEvents() []definition.Event {
	events := []definition.Event{definition.NewEvent(definition.EventTypeCreate, node(), 0)}
	for _, taskName := range []string{"job-task-0", "job-task-1"} {
		task := replicaSet(taskName)
		task.Spec.Template.Annotations = map[string]string{
			definition.ExecutionDurationAnnotationKey(consts.UserID): taskDuration.String(),
		}
		task.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: "batch/v1",
			Kind:       "Job",
			Name:       "smoke-job",
			UID:        jobOwnerUID,
			Controller: ptr.To(true),
		}}
		events = append(events, definition.NewEvent(definition.EventTypeCreate, task, 0))
	}
	return events
}

func node() *corev1.Node {
	resources := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("4"),
		corev1.ResourceMemory: resource.MustParse("8Gi"),
		corev1.ResourcePods:   resource.MustParse("110"),
	}
	n := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name + "-node"},
		Status:     corev1.NodeStatus{Capacity: resources, Allocatable: resources},
	}
	n.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Node"))
	return n
}

func replicaSet(rsName string) *appsv1.ReplicaSet {
	labels := map[string]string{"app": rsName}
	request := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("500m"),
		corev1.ResourceMemory: resource.MustParse("128Mi"),
	}
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Name: rsName, Namespace: "default"},
		Spec: appsv1.ReplicaSetSpec{
			Replicas: ptr.To[int32](1),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:      "main",
						Image:     "registry.example.com/smoke:1.0",
						Resources: corev1.ResourceRequirements{Requests: request, Limits: request},
					}},
				},
			},
		},
	}
	rs.SetGroupVersionKind(appsv1.SchemeGroupVersion.WithKind("ReplicaSet"))
	return rs
}

const constraintTaskDuration = time.Minute

func constraintEvents() []definition.Event {
	events := make([]definition.Event, 0, 3)
	for _, zone := range []string{"a", "b"} {
		n := node()
		n.Name = name + "-node-" + zone
		n.Labels = map[string]string{"zone": zone}
		events = append(events, definition.NewEvent(definition.EventTypeCreate, n, 0))
	}
	pinned := replicaSet("pinned")
	pinned.Spec.Template.Annotations = map[string]string{
		definition.ExecutionDurationAnnotationKey(consts.UserID): constraintTaskDuration.String(),
	}
	pinned.Spec.Template.Spec.NodeSelector = map[string]string{"zone": "a"}
	return append(events, definition.NewEvent(definition.EventTypeCreate, pinned, 0))
}
