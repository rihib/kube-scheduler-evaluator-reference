package main

import (
	"encoding/json"
	"fmt"

	"github.com/pfnet/kube-scheduler-evaluator-reference/internal/transitionlog"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	"k8s.io/apimachinery/pkg/api/resource"
)

type seriesRow struct {
	Time                     string
	FragmentationAmountMilli int64
	GPUFreeMilli             int64
	PendingGPURequestMilli   int64
}

type nodeState struct {
	capacity  map[string]int64
	allocated map[string]int64
	gpuModel  string
}

type replayState struct {
	nodes            map[string]*nodeState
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

func (s *replayState) apply(tr transitionlog.Line) error {
	handler, ok := replayHandlers[tr.Operation]
	if !ok {
		return nil
	}
	return handler(s, tr)
}

type replayHandler func(*replayState, transitionlog.Line) error

var replayHandlers = map[string]replayHandler{
	"register_node":   (*replayState).handleRegisterNode,
	"deregister_node": (*replayState).handleDeregisterNode,
	"create_task":     (*replayState).handleCreateTaskOrRecreate,
	"recreate":        (*replayState).handleCreateTaskOrRecreate,
	"assign_node":     (*replayState).handleAssignNode,
	"start":           (*replayState).handleStopWaiting,
	"complete":        (*replayState).handleStopWaiting,
	"delete":          (*replayState).handleStopWaiting,
	"reject":          (*replayState).handleStopWaiting,
	"release":         (*replayState).handleRelease,
}

func (s *replayState) handleRegisterNode(tr transitionlog.Line) error {
	switch tr.State {
	case "resource_capacity":
		m, err := transitionlog.ParseResourceMap(tr.After)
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

func (s *replayState) handleDeregisterNode(tr transitionlog.Line) error {
	delete(s.nodes, tr.ComponentID)
	return nil
}

func (s *replayState) handleCreateTaskOrRecreate(tr transitionlog.Line) error {
	if tr.State != "instance_status" {
		return nil
	}
	s.instanceTask[tr.ComponentID] = tr.TaskID
	s.pendingInstances[tr.ComponentID] = true
	return nil
}

func (s *replayState) handleAssignNode(tr transitionlog.Line) error {
	if tr.State != "allocated_resource" {
		return nil
	}
	m, err := transitionlog.ParseResourceMap(tr.After)
	if err != nil {
		return fmt.Errorf("node %s: %w", tr.ComponentID, err)
	}
	node := s.nodeOf(tr.ComponentID)
	for k, v := range m {
		node.allocated[k] += v
	}
	return nil
}

func (s *replayState) handleStopWaiting(tr transitionlog.Line) error {
	delete(s.pendingInstances, tr.ComponentID)
	return nil
}

func (s *replayState) handleRelease(tr transitionlog.Line) error {
	m, err := transitionlog.ParseResourceMap(tr.Before)
	if err != nil {
		return fmt.Errorf("node %s: %w", tr.ComponentID, err)
	}
	node := s.nodeOf(tr.ComponentID)
	for k, v := range m {
		node.allocated[k] -= v
	}
	return nil
}

func requestOf(tr transitionlog.Line) (fragmentation.Request, error) {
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

func requestsOf(lines []transitionlog.Line) (map[string]fragmentation.Request, []fragmentation.Request, error) {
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
		if tr.TaskImmutable.JobID != string(alibaba.AddedJobUID) {
			arrivals = append(arrivals, request)
		}
	}
	return byTask, arrivals, nil
}

func buildFragmentationSeries(recordText string) ([]seriesRow, error) {
	lines, err := transitionlog.Parse(recordText)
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
