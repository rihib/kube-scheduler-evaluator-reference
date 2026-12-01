// Command fragrate reads one scheduler's transition record and writes the
// time series of its cluster's fragmentation rate, free GPU, and pending
// GPU-request total (units/U07.md), for aggregate.py's
// 断片化率/待機しているPodのGPUの要求の合計 metrics.
package main

import (
	"fmt"
	"strconv"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
)

// seriesRow is one time point of the series buildFragmentationSeries writes:
// the amount of fragmentation (R3's FragmentationAmount, summed over every
// GPU node), the cluster's total free GPU share, and the total GPU share
// requested by Pods still pending at this time, all in milli-GPU units
// (decisions.md "1枚の容量は1000milliとする").
type seriesRow struct {
	Time                     string
	FragmentationAmountMilli int64
	GPUFreeMilli             int64
	PendingGPURequestMilli   int64
}

// nodeState accumulates one node's resource_capacity and allocated_resource
// totals as of the current point in the replay.
type nodeState struct {
	capacity  map[string]int64
	allocated map[string]int64
}

// replayState is every piece of mutable state buildFragmentationSeries
// threads through the replay, bundled into one struct (round1 review,
// maintainability Must: buildRow was taking 5 of these as separate
// parameters, a Data Clumps smell) so that buildFragmentationSeries' own body
// can shrink to "group by time, apply each line, snapshot", the same split
// aggregate.py's _World/_World.apply already uses on the Python side of this
// same replay logic.
type replayState struct {
	nodes map[string]*nodeState
	// instanceTask maps a Pod instance to its task, and taskRequest maps a
	// task to the fragmentation.Request it was matched to (by create_task/recreate
	// occurrence order, against requests). pendingInstances holds every
	// instance whose status is "pending" right now.
	instanceTask     map[string]string
	taskRequest      map[string]fragmentation.Request
	pendingInstances map[string]bool
	requests         []fragmentation.Request
	requestIdx       int
}

func newReplayState(requests []fragmentation.Request) *replayState {
	return &replayState{
		nodes:            map[string]*nodeState{},
		instanceTask:     map[string]string{},
		taskRequest:      map[string]fragmentation.Request{},
		pendingInstances: map[string]bool{},
		requests:         requests,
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

// apply dispatches tr to the handler for its operation (the same
// operation-name dispatch aggregate.py's _World.apply uses), or does nothing
// for an operation this series does not need (e.g. "start" is handled here,
// but a line this command has no handler for is simply not this replay's
// concern).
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
	"start":           (*replayState).handleStart,
	"complete":        (*replayState).handleCompleteOrDelete,
	"delete":          (*replayState).handleCompleteOrDelete,
	"release":         (*replayState).handleRelease,
}

func (s *replayState) handleRegisterNode(tr transitionLine) error {
	if tr.State != "resource_capacity" {
		return nil
	}
	m, err := parseResourceMap(tr.After)
	if err != nil {
		return fmt.Errorf("node %s: %w", tr.ComponentID, err)
	}
	s.nodeOf(tr.ComponentID).capacity = m
	return nil
}

func (s *replayState) handleDeregisterNode(tr transitionLine) error {
	delete(s.nodes, tr.ComponentID)
	return nil
}

// handleCreateTaskOrRecreate marks tr's instance pending and, the first time
// its task is seen, matches that task to the next unused request (round1
// review, correctness Must: a task's *re*created instance — e.g. its
// ReplicaSet controller replacing a completed Pod, which this experiment's
// Pods go through on every completion since each ReplicaSet keeps exactly 1
// replica, experiments/fgd-tetris/scenario's buildJob — must not consume a second
// request, and must not be dropped from pendingInstances, or
// pending_gpu_request_milli collapses to near 0 once recreates dominate).
func (s *replayState) handleCreateTaskOrRecreate(tr transitionLine) error {
	if tr.State != "instance_status" {
		return nil
	}
	s.instanceTask[tr.ComponentID] = tr.TaskID
	s.pendingInstances[tr.ComponentID] = true
	if _, ok := s.taskRequest[tr.TaskID]; !ok {
		if s.requestIdx >= len(s.requests) {
			return fmt.Errorf("more create_task transitions than requests (%d)", len(s.requests))
		}
		request := s.requests[s.requestIdx]
		if err := validateRequest(tr, request, s.requestIdx); err != nil {
			return err
		}
		s.taskRequest[tr.TaskID] = request
		s.requestIdx++
	}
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

func (s *replayState) handleStart(tr transitionLine) error {
	delete(s.pendingInstances, tr.ComponentID)
	return nil
}

func (s *replayState) handleCompleteOrDelete(tr transitionLine) error {
	delete(s.pendingInstances, tr.ComponentID)
	return nil
}

// handleRelease subtracts the allocation being freed: release's before
// carries the amount (after is always null), the way evaluator's own
// record.Manager writes it (aggregate.py's _World._apply_release does the
// Python-side equivalent).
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

// buildFragmentationSeries replays recordText's transitions (one scheduler's
// run) and, at each distinct virtual time, computes seriesRow against dist
// (FGD's arrival task distribution, built by the caller from requests, the
// same ordered list of every Pod's fragmentation.Request this run submitted,
// decisions.md "U05で移植したFGDの断片化の計算を、断片化率の時系列のコマンドで
// 使う"). requests must be in the same order the record's create_task
// transitions name new tasks, so the i-th create_task is matched to the i-th
// request (the record itself carries no GPU-share request for a still-
// pending Pod: experiments/fgd-tetris/scenario's buildJob puts it only in
// the Pod template's own annotations, which create_task's task_immutable
// does not carry).
//
// Its own body is only "group by time, apply each line to a replayState,
// snapshot" (round1 review, maintainability Must): the replay's state and
// per-operation logic live in replayState/replayHandlers above, the same
// split aggregate.py's _World/_World.apply already use for the Python side
// of this same replay.
//
// expected names the input version the record must have come from: the
// input identifier, seed and key-values its header must carry (round1 review,
// correctness Must) and the GPU nodes it must register (round2 review,
// correctness Must). Without those checks, a --seed/--rho/--pods/--nodes that
// does not match the run --record came from silently builds a different input
// version — a different arrival distribution and a different Pod submission
// order — and this command still exits 0 with a fragmentation series for the
// wrong run.
func buildFragmentationSeries(recordText string, requests []fragmentation.Request, expected expectedInput) ([]seriesRow, error) {
	header, lines, err := parseTransitionLines(recordText)
	if err != nil {
		return nil, err
	}
	if err := expected.validate(header, lines); err != nil {
		return nil, err
	}
	dist := fragmentation.BuildDistribution(requests)
	state := newReplayState(requests)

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
		nodeFGDState, ok := fgdNodeState(node)
		if !ok {
			continue
		}
		fragAmount += int64(fragmentation.FragmentationAmount(nodeFGDState, dist))
		for _, free := range nodeFGDState.GPUFreeMilli {
			gpuFree += free
		}
	}

	var pendingGPU int64
	for instance := range state.pendingInstances {
		task := state.instanceTask[instance]
		req, ok := state.taskRequest[task]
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

// fgdNodeState converts node's accumulated capacity/allocated totals into
// fragmentation.NodeState. ok is false for a node with no GPU resource at all (fgd's
// fragmentation calculation only applies to GPU nodes).
func fgdNodeState(node *nodeState) (fragmentation.NodeState, bool) {
	maxIndex := -1
	for k := range node.capacity {
		if m := gpuResourceKeyRE.FindStringSubmatch(k); m != nil {
			idx, _ := strconv.Atoi(m[1])
			if idx > maxIndex {
				maxIndex = idx
			}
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
		GPUFreeMilli: free,
	}, true
}
