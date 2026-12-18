package main

import (
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/pfnet/kube-scheduler-evaluator-reference/internal/transitionlog"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	"k8s.io/apimachinery/pkg/api/resource"
)

type node struct {
	capacity  map[string]int64
	allocated map[string]int64
	gpuModel  string
}

func (n *node) free(name string) int64 { return n.capacity[name] - n.allocated[name] }

func (n *node) release(m map[string]int64) {
	for k, v := range m {
		n.allocated[k] -= v
	}
}

func (n *node) allocate(m map[string]int64) {
	for k, v := range m {
		n.allocated[k] += v
	}
}

type request struct {
	cpu, memory int64
	gpu         fragmentation.Request
}

func (n *node) fits(r request) bool {
	if n.free("cpu") < r.cpu || n.free("memory") < r.memory {
		return false
	}
	if r.gpu.GPUCount > 0 && r.gpu.GPUType != "" && !slices.Contains(strings.Split(r.gpu.GPUType, "|"), n.gpuModel) {
		return false
	}
	var free []int64
	for key := range n.capacity {
		if kind, _, ok := adapter.ParseKey(key); ok && kind == alibaba.Kind {
			free = append(free, n.free(key))
		}
	}
	return gpusFit(free, r.gpu)
}

func gpusFit(free []int64, g fragmentation.Request) bool {
	if g.GPUCount == 1 && g.MilliGPU < alibaba.GPUMilli {
		return slices.ContainsFunc(free, func(f int64) bool { return f >= g.MilliGPU })
	}
	idle := 0
	for _, f := range free {
		if f == alibaba.GPUMilli {
			idle++
		}
	}
	return idle >= g.GPUCount
}

type replay struct {
	nodes map[string]*node
	tasks map[string]request
	ranks []float64
}

func requestOf(tr transitionlog.Line) (request, error) {
	if tr.TaskImmutable == nil {
		return request{}, fmt.Errorf("task %s: the line that creates it carries no task_immutable", tr.TaskID)
	}
	var r request
	for name, dst := range map[string]*int64{"cpu": &r.cpu, "memory": &r.memory} {
		raw, ok := tr.TaskImmutable.ResourceRequest[name]
		if !ok {
			continue
		}
		q, err := resource.ParseQuantity(raw)
		if err != nil {
			return request{}, fmt.Errorf("task %s: invalid %s quantity %q: %w", tr.TaskID, name, raw, err)
		}
		*dst = q.MilliValue()
	}
	raw, ok := tr.TaskImmutable.RequestDetail[alibaba.Kind]
	if !ok {
		return r, nil
	}
	detail, err := definition.NewRequestDetail(raw)
	if err != nil {
		return request{}, fmt.Errorf("task %s: its %s request detail is not JSON: %w", tr.TaskID, alibaba.Kind, err)
	}
	milliGPU, count, model, err := alibaba.ReadDetail(detail)
	if err != nil {
		return request{}, fmt.Errorf("task %s: %w", tr.TaskID, err)
	}
	r.gpu = fragmentation.Request{MilliGPU: milliGPU, GPUCount: count, GPUType: model}
	return r, nil
}

func placementRanks(recordText string) ([]float64, error) {
	lines, err := transitionlog.Parse(recordText)
	if err != nil {
		return nil, err
	}
	r := &replay{nodes: map[string]*node{}, tasks: map[string]request{}}
	for _, tr := range lines {
		if err := r.apply(tr); err != nil {
			return nil, err
		}
	}
	return r.ranks, nil
}

func (r *replay) apply(tr transitionlog.Line) error {
	handler, ok := replayHandlers[tr.Operation]
	if !ok {
		return nil
	}
	return handler(r, tr)
}

type replayHandler func(*replay, transitionlog.Line) error

var replayHandlers = map[string]replayHandler{
	"register_node":   (*replay).registerNode,
	"create_task":     (*replay).createTask,
	"deregister_node": (*replay).deregisterNode,
	"release":         (*replay).release,
	"assign_node":     (*replay).place,
}

func (r *replay) registerNode(tr transitionlog.Line) error {
	switch tr.State {
	case "resource_capacity":
		m, err := transitionlog.ParseResourceMap(tr.After)
		if err != nil {
			return fmt.Errorf("node %s: %w", tr.ComponentID, err)
		}
		r.nodeOf(tr.ComponentID).capacity = m
	case "node_attribute":
		var labels map[string]string
		if err := json.Unmarshal(tr.After, &labels); err != nil {
			return fmt.Errorf("node %s: the node's labels are not a map of strings: %w", tr.ComponentID, err)
		}
		r.nodeOf(tr.ComponentID).gpuModel = labels[alibaba.ModelKey]
	}
	return nil
}

func (r *replay) createTask(tr transitionlog.Line) error {
	if tr.State != "instance_status" {
		return nil
	}
	request, err := requestOf(tr)
	if err != nil {
		return err
	}
	r.tasks[tr.TaskID] = request
	return nil
}

func (r *replay) deregisterNode(tr transitionlog.Line) error {
	delete(r.nodes, tr.ComponentID)
	return nil
}

func (r *replay) release(tr transitionlog.Line) error {
	if tr.State != "allocated_resource" {
		return nil
	}
	m, err := transitionlog.ParseResourceMap(tr.Before)
	if err != nil {
		return fmt.Errorf("node %s: %w", tr.ComponentID, err)
	}
	if n, ok := r.nodes[tr.ComponentID]; ok {
		n.release(m)
	}
	return nil
}

func (r *replay) place(tr transitionlog.Line) error {
	if tr.State != "allocated_resource" {
		return nil
	}
	m, err := transitionlog.ParseResourceMap(tr.After)
	if err != nil {
		return fmt.Errorf("node %s: %w", tr.ComponentID, err)
	}
	request, ok := r.tasks[tr.TaskID]
	if !ok {
		return fmt.Errorf("task %s is placed on %s but the record never created it", tr.TaskID, tr.ComponentID)
	}
	rank, err := rankOf(r.nodes, request, tr.ComponentID)
	if err != nil {
		return fmt.Errorf("task %s: %w", tr.TaskID, err)
	}
	r.ranks = append(r.ranks, rank)
	r.nodes[tr.ComponentID].allocate(m)
	return nil
}

func (r *replay) nodeOf(id string) *node {
	n, ok := r.nodes[id]
	if !ok {
		n = &node{capacity: map[string]int64{}, allocated: map[string]int64{}}
		r.nodes[id] = n
	}
	return n
}

func rankOf(nodes map[string]*node, r request, chosen string) (float64, error) {
	var names []string
	for name, n := range nodes {
		if n.fits(r) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	index := sort.SearchStrings(names, chosen)
	if index == len(names) || names[index] != chosen {
		return 0, fmt.Errorf("the chosen node %s does not fit the Pod by the record", chosen)
	}
	return float64(index) / float64(len(names)), nil
}

func summarize(ranks []float64) (median, mean string) {
	if len(ranks) == 0 {
		return "", ""
	}
	sorted := append([]float64(nil), ranks...)
	sort.Float64s(sorted)
	var sum float64
	for _, r := range ranks {
		sum += r
	}
	format := func(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }
	return format(medianOf(sorted)), format(sum / float64(len(ranks)))
}

func medianOf(sorted []float64) float64 {
	middle := len(sorted) / 2
	if len(sorted)%2 == 0 {
		return (sorted[middle-1] + sorted[middle]) / 2
	}
	return sorted[middle]
}
