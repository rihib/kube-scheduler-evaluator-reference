package main

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/consts"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// scenarioName is the name of the scenario built by gpu2023Events.
const scenarioName = "gpu2023"

const schedulerName = "default-scheduler"

// gpu2023Events builds the events of the full openb scenario from the node list and
// the pod list in openb's CSV shape: the nodes are created, the pods arrive, and the
// nodes are deleted after every pod has finished. GPUs are the nvidia.com/gpu
// extended resource.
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
	return append(events, nodeDeletions(nodes)...), nil
}

// nodeDeletions deletes all nodes after all pods have finished.
func nodeDeletions(nodes []*corev1.Node) []definition.Event {
	events := make([]definition.Event, 0, len(nodes))
	for i, node := range nodes {
		interval := time.Duration(0)
		if i == 0 {
			interval = clusterdata.NodeDeletionDelay
		}
		events = append(events, definition.NewEvent(definition.EventTypeDelete, node, interval))
	}
	return events
}

// buildNode builds a Node whose GPUs (if any) are the nvidia.com/gpu
// extended resource.
func buildNode(name string, cpuMilli, memoryMiB, gpuCount int64, model string) *corev1.Node {
	node := clusterdata.NodeBase(name, cpuMilli, memoryMiB, model)
	if gpuCount > 0 {
		node.Status.Capacity[corev1.ResourceName("nvidia.com/gpu")] = resource.MustParse(fmt.Sprintf("%d", gpuCount))
	}
	clusterdata.FinalizeNodeCapacity(node)
	return node
}

// name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time
// openb-pod-0035,16000,32768,1,1000,V100M16|V100M32,LS,Running,9967058,9968575,9967063
func podEvents(podList io.Reader, schedulerName string) ([]definition.Event, error) {
	var events []definition.Event
	reader := csv.NewReader(podList)
	reader.FieldsPerRecord = -1
	reader.TrimLeadingSpace = true

	var (
		previousJob       *appsv1.ReplicaSet
		previousCreation  int64
		havePreviousEvent bool
	)

	for {
		record, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("csv read error: %w", err)
		}
		if len(record) < 11 {
			return nil, fmt.Errorf("clusterdata: malformed record (len=%d)", len(record))
		}

		podName := strings.TrimSpace(record[0])
		if strings.EqualFold(podName, "name") {
			continue
		}
		if podName == "" {
			return nil, fmt.Errorf("clusterdata: record with empty pod name")
		}
		cpuMilli, err := clusterdata.ParseIntField(record[1], "cpu_milli")
		if err != nil {
			return nil, err
		}
		memoryMiB, err := clusterdata.ParseIntField(record[2], "memory_mib")
		if err != nil {
			return nil, err
		}
		gpuCount, err := clusterdata.ParseIntField(record[3], "num_gpu")
		if err != nil {
			return nil, err
		}
		gpuMilli, err := clusterdata.ParseIntField(record[4], "gpu_milli")
		if err != nil {
			return nil, err
		}
		gpuSpec := strings.TrimSpace(record[5])
		qos := strings.TrimSpace(record[6])
		creationTime, err := clusterdata.ParseIntField(record[8], "creation_time")
		if err != nil {
			return nil, err
		}
		deletionTime, err := clusterdata.ParseIntField(record[9], "deletion_time")
		if err != nil {
			return nil, err
		}
		durationSeconds := deletionTime - creationTime
		if durationSeconds < 0 {
			return nil, fmt.Errorf("clusterdata: negative execution duration for %s", podName)
		}
		executionDuration := time.Duration(durationSeconds) * time.Second

		if !havePreviousEvent {
			previousJob = buildJob(
				schedulerName,
				podName,
				cpuMilli,
				memoryMiB,
				gpuCount,
				gpuMilli,
				gpuSpec,
				qos,
				executionDuration,
			)
			previousCreation = creationTime
			havePreviousEvent = true
			continue
		}

		intervalSeconds := creationTime - previousCreation
		if intervalSeconds < 0 {
			return nil, fmt.Errorf("clusterdata: negative interval between pod creations: %d - %d", creationTime, previousCreation)
		}
		interval := time.Duration(intervalSeconds) * time.Second
		if interval <= 0 {
			interval = clusterdata.DefaultInterval
		}

		events = append(events, definition.NewEvent(
			definition.EventTypeCreate,
			previousJob,
			interval,
		))

		previousJob = buildJob(
			schedulerName,
			podName,
			cpuMilli,
			memoryMiB,
			gpuCount,
			gpuMilli,
			gpuSpec,
			qos,
			executionDuration,
		)
		previousCreation = creationTime
	}

	if havePreviousEvent {
		events = append(events, definition.NewEvent(
			definition.EventTypeCreate,
			previousJob,
			clusterdata.DefaultInterval,
		))
	}

	return events, nil
}

// buildJob builds the ReplicaSet for a pod whose GPU request (if any) is
// the nvidia.com/gpu extended resource plus gpu2023's own gpu-milli
// annotation.
func buildJob(
	schedulerName, podName string,
	cpuMilli, memoryMiB, gpuCount, gpuMilli int64,
	gpuSpec, qos string,
	executionDuration time.Duration,
) *appsv1.ReplicaSet {
	job := clusterdata.JobBase(schedulerName, podName, cpuMilli, memoryMiB, gpuSpec, qos, executionDuration)

	gpuMilliAnnotationKey := fmt.Sprintf("%s/gpu-milli", consts.UserID)
	job.Spec.Template.Annotations[gpuMilliAnnotationKey] = fmt.Sprintf("%d", gpuMilli)

	// A Pod that needs no GPU asks for none: a zero request would be recorded against
	// whatever node it lands on, including nodes that have no GPU capacity to hold it.
	if gpuCount > 0 {
		gpuQuantity := resource.MustParse(fmt.Sprintf("%d", gpuCount))
		job.Spec.Template.Spec.Containers[0].Resources.Requests["nvidia.com/gpu"] = gpuQuantity
		job.Spec.Template.Spec.Containers[0].Resources.Limits["nvidia.com/gpu"] = gpuQuantity
	}

	return job
}

// nodeCreations reads the openb node CSV from r and builds a Node and a
// Create event for every row.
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
