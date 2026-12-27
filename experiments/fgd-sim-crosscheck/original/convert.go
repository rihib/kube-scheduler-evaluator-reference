package original

import (
	"fmt"
	"io"
	"strconv"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

var baseTime = time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)

type Line struct {
	Time          time.Time `json:"time"`
	Seq           int       `json:"seq"`
	Operation     string    `json:"operation"`
	ComponentID   string    `json:"component_id"`
	TaskID        string    `json:"task_id,omitempty"`
	State         string    `json:"state"`
	StateKey      string    `json:"state_key,omitempty"`
	Before        any       `json:"before,omitempty"`
	After         any       `json:"after,omitempty"`
	TaskImmutable any       `json:"task_immutable,omitempty"`
}

type taskImmutable struct {
	Owner           string            `json:"owner"`
	Group           string            `json:"group"`
	JobID           string            `json:"job_id"`
	ResourceRequest map[string]string `json:"resource_request"`
	ResourceLimit   map[string]string `json:"resource_limit"`
	RequestDetail   map[string]any    `json:"request_detail,omitempty"`
	Priority        int               `json:"priority"`
}

func Convert(events []definition.Event, log, snapshot io.Reader) ([]Line, error) {
	outcomes, err := readLog(log)
	if err != nil {
		return nil, err
	}
	indexes, err := readGPUIndexes(snapshot)
	if err != nil {
		return nil, err
	}

	var w lineWriter
	nodes := map[string]bool{}
	for _, e := range events {
		if node, ok := e.Object().(*corev1.Node); ok {
			nodes[node.Name] = true
		}
	}
	podCount := 0
	w.now = baseTime
	for _, e := range events {
		w.now = w.now.Add(e.Interval())
		switch obj := e.Object().(type) {
		case *corev1.Node:
			if err := w.registerNode(obj); err != nil {
				return nil, err
			}
		case *appsv1.ReplicaSet:
			if podCount >= len(outcomes.order) {
				return nil, fmt.Errorf("original.Convert: the log tried %d pods, but the rebuilt input has more, starting with %s", len(outcomes.order), obj.Name)
			}
			if logged := outcomes.order[podCount]; logged != obj.Name {
				return nil, fmt.Errorf("original.Convert: the %dth pod the log tried is %s, but the rebuilt input has %s there; the input was not rebuilt the way the simulator was run", podCount, logged, obj.Name)
			}
			if err := w.pod(obj, outcomes, indexes, nodes); err != nil {
				return nil, err
			}
			podCount++
		}
	}
	if podCount < len(outcomes.order) {
		return nil, fmt.Errorf("original.Convert: the log tried %d pods, but the rebuilt input has only %d", len(outcomes.order), podCount)
	}
	return w.lines, nil
}

type lineWriter struct {
	now   time.Time
	lines []Line
}

func (w *lineWriter) add(l Line) {
	l.Time = w.now
	l.Seq = len(w.lines) + 1
	w.lines = append(w.lines, l)
}

func (w *lineWriter) registerNode(node *corev1.Node) error {
	gpus, err := alibaba.NodeGPUCount(node)
	if err != nil {
		return fmt.Errorf("original.Convert: %w", err)
	}
	capacity := map[string]string{}
	for _, name := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory, corev1.ResourcePods} {
		if q, ok := node.Status.Capacity[name]; ok {
			capacity[string(name)] = q.String()
		}
	}
	for i := range gpus {
		capacity[adapter.Key(alibaba.Kind, i)] = strconv.Itoa(alibaba.GPUMilli)
	}
	register := func(state string, after any) {
		w.add(Line{Operation: "register_node", ComponentID: node.Name, State: state, After: after})
	}
	register("node_information", true)
	register("available", true)
	register("resource_capacity", capacity)
	register("node_attribute", node.Labels)
	return nil
}

func (w *lineWriter) pod(rs *appsv1.ReplicaSet, outcomes logOutcomes, indexes map[string][]int, nodes map[string]bool) error {
	name := rs.Name
	node, placed := outcomes.scheduled[name]
	if !placed && !outcomes.failed[name] {
		return fmt.Errorf("original.Convert: the log has no outcome for pod %s", name)
	}
	if placed && !nodes[node] {
		return fmt.Errorf("original.Convert: the log placed pod %s on node %s, which the rebuilt input does not have", name, node)
	}

	template := rs.Spec.Template
	pod := &corev1.Pod{ObjectMeta: template.ObjectMeta, Spec: template.Spec}
	milli, count, err := alibaba.RequestOf(pod.Annotations)
	if err != nil {
		return fmt.Errorf("original.Convert: pod %s: %w", name, err)
	}
	request := sumOf(pod.Spec.Containers, func(c corev1.Container) corev1.ResourceList { return c.Resources.Requests })
	limit := sumOf(pod.Spec.Containers, func(c corev1.Container) corev1.ResourceList { return c.Resources.Limits })
	taskID := rs.Namespace + "/" + name
	jobID := taskID
	if controller := metav1.GetControllerOf(rs); controller != nil {
		jobID = rs.Namespace + "/" + controller.Name
	}
	immutable := taskImmutable{Group: rs.Namespace, JobID: jobID, ResourceRequest: request, ResourceLimit: limit}
	if count > 0 {
		shares := make([]string, count)
		for i := range shares {
			shares[i] = strconv.FormatInt(milli, 10)
		}
		detail := map[string]any{"shares": shares}
		if model := pod.Annotations[alibaba.ModelKey]; model != "" {
			detail["model"] = model
		}
		immutable.RequestDetail = map[string]any{alibaba.Kind: detail}
	}

	instance := "instance-" + name
	w.add(Line{Operation: "create_task", ComponentID: instance, TaskID: taskID, State: "instance_status", After: "pending", TaskImmutable: immutable})
	w.add(Line{Operation: "create_task", ComponentID: instance, TaskID: taskID, State: "assigned_node"})
	if !placed {
		w.add(Line{Operation: "reject", ComponentID: instance, TaskID: taskID, State: "instance_status", Before: "pending", After: "rejected"})
		return nil
	}

	allocation := map[string]string{}
	for k, v := range request {
		allocation[k] = v
	}
	if count > 0 {
		chosen := indexes[name]
		if len(chosen) != count {
			return fmt.Errorf("original.Convert: pod %s asks for %d GPUs, but the snapshot lists %d GPU indexes for it", name, count, len(chosen))
		}
		for _, i := range chosen {
			allocation[adapter.Key(alibaba.Kind, i)] = strconv.FormatInt(milli, 10)
		}
	}
	w.add(Line{Operation: "assign_node", ComponentID: instance, TaskID: taskID, State: "assigned_node", After: node})
	w.add(Line{Operation: "assign_node", ComponentID: node, TaskID: taskID, State: "allocated_resource", StateKey: instance, After: allocation})
	w.add(Line{Operation: "start", ComponentID: instance, TaskID: taskID, State: "instance_status", Before: "pending", After: "running"})
	return nil
}

func sumOf(containers []corev1.Container, pick func(corev1.Container) corev1.ResourceList) map[string]string {
	total := corev1.ResourceList{}
	for _, c := range containers {
		for name, q := range pick(c) {
			sum := total[name]
			sum.Add(q)
			total[name] = sum
		}
	}
	out := make(map[string]string, len(total))
	for name, q := range total {
		out[string(name)] = q.String()
	}
	return out
}
