package main

import (
	"fmt"
	"io"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/consts"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

const scenarioName = "gpu2023"

const schedulerName = "default-scheduler"

func gpu2023Events(nodeList, podList io.Reader) ([]definition.Event, error) {
	nodes, events, err := nodeCreations(nodeList)
	if err != nil {
		return nil, err
	}
	podEvents, err := podEvents(podList, schedulerName)
	if err != nil {
		return nil, err
	}
	events = append(events, podEvents...)
	return append(events, clusterdata.NodeDeleteEvents(nodes)...), nil
}

func buildNode(name string, cpuMilli, memoryMiB, gpuCount int64, model string) *corev1.Node {
	node := clusterdata.NodeBase(name, cpuMilli, memoryMiB, model)
	if gpuCount > 0 {
		node.Status.Capacity[corev1.ResourceName("nvidia.com/gpu")] = resource.MustParse(fmt.Sprintf("%d", gpuCount))
	}
	clusterdata.FinalizeNodeCapacity(node)
	return node
}

func podEvents(podList io.Reader, schedulerName string) ([]definition.Event, error) {
	pods, err := clusterdata.ReadPods(podList)
	if err != nil {
		return nil, err
	}

	events := make([]definition.Event, 0, len(pods))
	for i, p := range pods {
		durationSeconds := p.DeletionTime - p.CreationTime
		if durationSeconds < 0 {
			return nil, fmt.Errorf("clusterdata: negative execution duration for %s", p.Name)
		}
		job := buildJob(
			schedulerName, p.Name, p.CPUMilli, p.MemoryMiB, p.GPUCount, p.GPUMilli, p.GPUSpec, p.QoS,
			time.Duration(durationSeconds)*time.Second,
		)

		var interval time.Duration
		if i > 0 {
			intervalSeconds := p.CreationTime - pods[i-1].CreationTime
			if intervalSeconds < 0 {
				return nil, fmt.Errorf("clusterdata: negative interval between pod creations: %s (%d) created before %s (%d)", p.Name, p.CreationTime, pods[i-1].Name, pods[i-1].CreationTime)
			}
			interval = time.Duration(intervalSeconds) * time.Second
		}
		events = append(events, definition.NewEvent(definition.EventTypeCreate, job, interval))
	}
	return events, nil
}

func buildJob(
	schedulerName, podName string,
	cpuMilli, memoryMiB, gpuCount, gpuMilli int64,
	gpuSpec, qos string,
	executionDuration time.Duration,
) *appsv1.ReplicaSet {
	job := clusterdata.JobBase(schedulerName, podName, cpuMilli, memoryMiB, gpuSpec, qos, executionDuration)

	gpuMilliAnnotationKey := fmt.Sprintf("%s/gpu-milli", consts.UserID)
	job.Spec.Template.Annotations[gpuMilliAnnotationKey] = fmt.Sprintf("%d", gpuMilli)

	if gpuCount > 0 {
		gpuQuantity := resource.MustParse(fmt.Sprintf("%d", gpuCount))
		job.Spec.Template.Spec.Containers[0].Resources.Requests["nvidia.com/gpu"] = gpuQuantity
		job.Spec.Template.Spec.Containers[0].Resources.Limits["nvidia.com/gpu"] = gpuQuantity
	}

	return job
}

func nodeCreations(r io.Reader) ([]*corev1.Node, []definition.Event, error) {
	records, err := clusterdata.ReadNodes(r)
	if err != nil {
		return nil, nil, err
	}

	nodes := make([]*corev1.Node, 0, len(records))
	events := make([]definition.Event, 0, len(records))
	for _, rec := range records {
		node := buildNode(rec.Name, rec.CPUMilli, rec.MemoryMiB, rec.GPUCount, rec.Model)
		nodes = append(nodes, node)
		events = append(events, definition.NewEvent(definition.EventTypeCreate, node, clusterdata.DefaultInterval))
	}

	return nodes, events, nil
}
