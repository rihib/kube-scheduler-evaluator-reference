package main

import (
	"encoding/json"
	"fmt"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	"k8s.io/apimachinery/pkg/api/resource"
)

// seriesRow is one time point of the series: the amount of fragmentation (summed over every
// GPU node), the cluster's total free GPU share, and the total GPU share requested by the
// Pods still pending at this time, all in milli-GPU.
type seriesRow struct {
	Time                     string
	FragmentationAmountMilli int64
	GPUFreeMilli             int64
	PendingGPURequestMilli   int64
}

// nodeState accumulates one node's capacity and allocation as of the current point in the
// replay, and the GPU model its labels name ("" if they name none).
type nodeState struct {
	capacity  map[string]int64
	allocated map[string]int64
	gpuModel  string
}

// replayState is everything the replay of a record carries from one line to the next.
type replayState struct {
	nodes map[string]*nodeState
	// instanceTask maps a Pod instance to its task, taskRequest maps a task to its
	// request, and pendingInstances holds every instance whose status is "pending" now.
	instanceTask     map[string]string
	taskRequest      map[string]fragmentation.Request
	pendingInstances map[string]bool
}

func newReplayState(taskRequest map[string]fragmentation.Request) *replayState {
	return &replayState{
		nodes:            map[string]*nodeState{},
		instanceTask:     map[string]string{},
		taskRequest:      taskRequest,
		pendingInstances: map[string]bool{},
	}
}

func (s *replayState) nodeOf(id string) *nodeState {
	n, ok := s.nodes[id]
	if !ok {
		n = &nodeState{capacity: map[string]int64{}, allocated: map[string]int64{}}
		s.nodes[id] = n
	}
	return n
}

// apply dispatches tr to the handler of its operation. An operation the series does not
// need is not this replay's concern.
func (s *replayState) apply(tr transitionLine) error {
	handler, ok := replayHandlers[tr.Operation]
	if !ok {
		return nil
	}
	return handler(s, tr)
}

type replayHandler func(*replayState, transitionLine) error

var replayHandlers = map[string]replayHandler{
	"register_node":   (*replayState).handleRegisterNode,
	"deregister_node": (*replayState).handleDeregisterNode,
	"create_task":     (*replayState).handleCreateTaskOrRecreate,
	"recreate":        (*replayState).handleCreateTaskOrRecreate,
	"assign_node":     (*replayState).handleAssignNode,
	"start":           (*replayState).handleStopWaiting,
	"complete":        (*replayState).handleStopWaiting,
	"delete":          (*replayState).handleStopWaiting,
	"release":         (*replayState).handleRelease,
}

// handleRegisterNode takes a node's capacity, or the labels from which its GPU model is
// read: the two are separate lines of the record.
func (s *replayState) handleRegisterNode(tr transitionLine) error {
	switch tr.State {
	case "resource_capacity":
		m, err := parseResourceMap(tr.After)
		if err != nil {
			return fmt.Errorf("node %s: %w", tr.ComponentID, err)
		}
		s.nodeOf(tr.ComponentID).capacity = m
	case "node_attribute":
		var labels map[string]string
		if len(tr.After) > 0 {
			if err := json.Unmarshal(tr.After, &labels); err != nil {
				return fmt.Errorf("node %s: the node's labels are not a map of strings: %w", tr.ComponentID, err)
			}
		}
		s.nodeOf(tr.ComponentID).gpuModel = labels[alibaba.ModelKey]
	}
	return nil
}

func (s *replayState) handleDeregisterNode(tr transitionLine) error {
	delete(s.nodes, tr.ComponentID)
	return nil
}

// handleCreateTaskOrRecreate marks tr's instance pending. A recreated instance (a
// controller replacing a Pod that ended) waits with the request of its task, so it is not a
// new arrival.
func (s *replayState) handleCreateTaskOrRecreate(tr transitionLine) error {
	if tr.State != "instance_status" {
		return nil
	}
	s.instanceTask[tr.ComponentID] = tr.TaskID
	s.pendingInstances[tr.ComponentID] = true
	return nil
}

func (s *replayState) handleAssignNode(tr transitionLine) error {
	if tr.State != "allocated_resource" {
		return nil
	}
	m, err := parseResourceMap(tr.After)
	if err != nil {
		return fmt.Errorf("node %s: %w", tr.ComponentID, err)
	}
	node := s.nodeOf(tr.ComponentID)
	for k, v := range m {
		node.allocated[k] += v
	}
	return nil
}

// handleStopWaiting takes an instance out of the waiting ones: it started, completed or
// was deleted.
func (s *replayState) handleStopWaiting(tr transitionLine) error {
	delete(s.pendingInstances, tr.ComponentID)
	return nil
}

// handleRelease subtracts the allocation being freed: the amount is in before, and after
// is always null.
func (s *replayState) handleRelease(tr transitionLine) error {
	m, err := parseResourceMap(tr.Before)
	if err != nil {
		return fmt.Errorf("node %s: %w", tr.ComponentID, err)
	}
	node := s.nodeOf(tr.ComponentID)
	for k, v := range m {
		node.allocated[k] -= v
	}
	return nil
}

// requestOf reads the request of the task a create_task line creates: the CPU its containers
// ask for (none, if the record has no resource request) and the share, number and model of the
// GPUs its request detail asks for (none, if it has no detail of the GPU adapter).
func requestOf(tr transitionLine) (fragmentation.Request, error) {
	if tr.TaskImmutable == nil {
		return fragmentation.Request{}, fmt.Errorf("task %s: the line that creates it carries no task_immutable", tr.TaskID)
	}
	var milliCPU int64
	if raw, ok := tr.TaskImmutable.ResourceRequest["cpu"]; ok {
		q, err := resource.ParseQuantity(raw)
		if err != nil {
			return fragmentation.Request{}, fmt.Errorf("task %s: invalid cpu quantity %q in its resource_request: %w", tr.TaskID, raw, err)
		}
		milliCPU = q.MilliValue()
	}
	request := fragmentation.Request{MilliCPU: milliCPU}
	raw, ok := tr.TaskImmutable.RequestDetail[alibaba.Kind]
	if !ok {
		return request, nil
	}
	detail, err := definition.NewRequestDetail(raw)
	if err != nil {
		return fragmentation.Request{}, fmt.Errorf("task %s: its %s request detail is not JSON: %w", tr.TaskID, alibaba.Kind, err)
	}
	milliGPU, count, model, err := alibaba.ReadDetail(detail)
	if err != nil {
		return fragmentation.Request{}, fmt.Errorf("task %s: %w", tr.TaskID, err)
	}
	request.MilliGPU, request.GPUCount, request.GPUType = milliGPU, count, model
	return request, nil
}

// requestsOf reads the request of every task the record creates, by task and in the order
// the tasks arrived.
func requestsOf(lines []transitionLine) (map[string]fragmentation.Request, []fragmentation.Request, error) {
	byTask := map[string]fragmentation.Request{}
	var arrivals []fragmentation.Request
	for _, tr := range lines {
		if tr.Operation != "create_task" || tr.State != "instance_status" {
			continue
		}
		request, err := requestOf(tr)
		if err != nil {
			return nil, nil, err
		}
		byTask[tr.TaskID] = request
		arrivals = append(arrivals, request)
	}
	return byTask, arrivals, nil
}

// buildFragmentationSeries replays recordText (one scheduler's run) and, at each distinct
// virtual time, computes a seriesRow against the arrival distribution of the tasks the run
// created, which the whole record gives before the replay starts.
func buildFragmentationSeries(recordText string) ([]seriesRow, error) {
	lines, err := parseTransitionLines(recordText)
	if err != nil {
		return nil, err
	}
	byTask, arrivals, err := requestsOf(lines)
	if err != nil {
		return nil, err
	}
	dist := fragmentation.BuildDistribution(arrivals)
	state := newReplayState(byTask)

	var rows []seriesRow
	i, n := 0, len(lines)
	for i < n {
		t := lines[i].Time
		j := i
		for j < n && lines[j].Time == t {
			if err := state.apply(lines[j]); err != nil {
				return nil, err
			}
			j++
		}
		rows = append(rows, buildRow(t, state, dist))
		i = j
	}
	return rows, nil
}

func buildRow(t string, state *replayState, dist fragmentation.Distribution) seriesRow {
	var fragAmount, gpuFree int64
	for _, node := range state.nodes {
		nodeFragmentationState, ok := fragmentationNodeState(node)
		if !ok {
			continue
		}
		fragAmount += int64(fragmentation.FragmentationAmount(nodeFragmentationState, dist))
		for _, free := range nodeFragmentationState.GPUFreeMilli {
			gpuFree += free
		}
	}

	var pendingGPU int64
	for instance := range state.pendingInstances {
		req, ok := state.taskRequest[state.instanceTask[instance]]
		if !ok {
			continue
		}
		pendingGPU += req.MilliGPU * int64(req.GPUCount)
	}

	return seriesRow{
		Time:                     t,
		FragmentationAmountMilli: fragAmount,
		GPUFreeMilli:             gpuFree,
		PendingGPURequestMilli:   pendingGPU,
	}
}

// fragmentationNodeState turns a node's accumulated capacity and allocation into the node
// the fragmentation is measured on. ok is false for a node with no GPU at all, which takes
// no part in the series.
func fragmentationNodeState(node *nodeState) (fragmentation.NodeState, bool) {
	maxIndex := -1
	for k := range node.capacity {
		if kind, index, ok := adapter.ParseKey(k); ok && kind == alibaba.Kind && index > maxIndex {
			maxIndex = index
		}
	}
	if maxIndex < 0 {
		return fragmentation.NodeState{}, false
	}
	free := make([]int64, maxIndex+1)
	for i := range free {
		key := adapter.Key(alibaba.Kind, i)
		free[i] = node.capacity[key] - node.allocated[key]
	}
	return fragmentation.NodeState{
		MilliCPUFree: node.capacity["cpu"] - node.allocated["cpu"],
		GPUType:      node.gpuModel,
		GPUFreeMilli: free,
	}, true
}
