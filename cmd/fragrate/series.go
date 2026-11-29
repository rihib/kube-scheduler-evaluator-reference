// Command fragrate reads one scheduler's transition record and writes the
// time series of its cluster's fragmentation rate, free GPU, and pending
// GPU-request total (units/U07.md), for aggregate.py's
// 断片化率/待機しているPodのGPUの要求の合計 metrics.
package main

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
	"k8s.io/apimachinery/pkg/api/resource"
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

// recordHeader is the subset of record.go's header line this command needs
// to confirm --record actually came from the --nodes/--pods/--seed/--rho run
// the caller named (round1 review, correctness Must): without this check, a
// mismatched --seed/--rho/--pods builds the wrong input version, silently
// misaligning the create_task-to-Request order (buildFragmentationSeries'
// own doc comment) and the arrival distribution, and still exits 0.
type recordHeader struct {
	Input struct {
		InputSeed    string  `json:"input_seed"`
		Rho          float64 `json:"rho"`
		TraceVersion string  `json:"trace_version"`
	} `json:"input"`
}

// expectedHeader is the input_seed/rho/trace_version the caller's --seed/
// --rho/--pods actually asked for, to confirm against a record's header
// (cmd/run/main.go does the same comparison when it builds a run's header in
// the first place).
type expectedHeader struct {
	InputSeed    string
	Rho          float64
	TraceVersion string
}

// validate fails when header does not name the same input version as
// expected, instead of letting a mismatched run quietly produce a
// fragmentation series for the wrong input.
func (e expectedHeader) validate(header recordHeader) error {
	if header.Input.InputSeed != e.InputSeed {
		return fmt.Errorf("fragrate: record's input_seed %q does not match --seed %q", header.Input.InputSeed, e.InputSeed)
	}
	if header.Input.Rho != e.Rho {
		return fmt.Errorf("fragrate: record's rho %v does not match --rho %v", header.Input.Rho, e.Rho)
	}
	if header.Input.TraceVersion != e.TraceVersion {
		return fmt.Errorf("fragrate: record's trace_version %q does not match --pods's trace version %q", header.Input.TraceVersion, e.TraceVersion)
	}
	return nil
}

// transitionLine is the subset of record.go's Transition this command reads
// off one line of the record body (aggregate.py's Transition mirrors the
// same fields on the Python side).
type transitionLine struct {
	Time        string          `json:"time"`
	Seq         int64           `json:"seq"`
	Operation   string          `json:"operation"`
	ComponentID string          `json:"component_id"`
	TaskID      string          `json:"task_id"`
	State       string          `json:"state"`
	StateKey    string          `json:"state_key"`
	Before      json.RawMessage `json:"before"`
	After       json.RawMessage `json:"after"`
}

// gpuResourceKeyRE matches a node's per-GPU resource_capacity/allocated_resource
// key (decisions.md "遷移の記録のallocated_resourceには、GPU1枚ごとの値を残す";
// evaluator's prependreactor.go writes these as "gpu-0", "gpu-1", ...).
var gpuResourceKeyRE = regexp.MustCompile(`^gpu-(\d+)$`)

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
	// task to the fgd.Request it was matched to (by create_task/recreate
	// occurrence order, against requests). pendingInstances holds every
	// instance whose status is "pending" right now.
	instanceTask     map[string]string
	taskRequest      map[string]fgd.Request
	pendingInstances map[string]bool
	requests         []fgd.Request
	requestIdx       int
}

func newReplayState(requests []fgd.Request) *replayState {
	return &replayState{
		nodes:            map[string]*nodeState{},
		instanceTask:     map[string]string{},
		taskRequest:      map[string]fgd.Request{},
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
		return fmt.Errorf("fragrate: node %s: %w", tr.ComponentID, err)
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
// replica, scenarios/clusterdata's buildJobBase — must not consume a second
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
			return fmt.Errorf("fragrate: more create_task transitions than requests (%d)", len(s.requests))
		}
		s.taskRequest[tr.TaskID] = s.requests[s.requestIdx]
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
		return fmt.Errorf("fragrate: node %s: %w", tr.ComponentID, err)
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
// carries the amount (after is always null), the same as record.go's own
// release (aggregate.py's _World._apply_release does the Python-side
// equivalent).
func (s *replayState) handleRelease(tr transitionLine) error {
	m, err := parseResourceMap(tr.Before)
	if err != nil {
		return fmt.Errorf("fragrate: node %s: %w", tr.ComponentID, err)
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
// same ordered list of every Pod's fgd.Request this run submitted,
// decisions.md "U05で移植したFGDの断片化の計算を、断片化率の時系列のコマンドで
// 使う"). requests must be in the same order the record's create_task
// transitions name new tasks, so the i-th create_task is matched to the i-th
// request (the record itself carries no GPU-share request for a still-
// pending Pod: scenarios/clusterdata's buildInputVersionJob puts it only in
// the Pod template's own annotations, which create_task's task_immutable
// does not carry).
//
// Its own body is only "group by time, apply each line to a replayState,
// snapshot" (round1 review, maintainability Must): the replay's state and
// per-operation logic live in replayState/replayHandlers above, the same
// split aggregate.py's _World/_World.apply already use for the Python side
// of this same replay.
//
// expected names the input_seed/rho/trace_version the record's header must
// carry (round1 review, correctness Must): without this check, a --seed/
// --rho/--pods that does not match the run --record came from silently
// builds a different input version — a different arrival distribution and a
// different Pod submission order — and this command still exits 0 with a
// fragmentation series for the wrong run.
func buildFragmentationSeries(recordText string, requests []fgd.Request, expected expectedHeader) ([]seriesRow, error) {
	header, lines, err := parseTransitionLines(recordText)
	if err != nil {
		return nil, err
	}
	if err := expected.validate(header); err != nil {
		return nil, err
	}
	dist := fgd.BuildDistribution(requests)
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

func buildRow(t string, state *replayState, dist fgd.Distribution) seriesRow {
	var fragAmount, gpuFree int64
	for _, node := range state.nodes {
		nodeFGDState, ok := fgdNodeState(node)
		if !ok {
			continue
		}
		fragAmount += int64(fgd.FragmentationAmount(nodeFGDState, dist))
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
// fgd.NodeState. ok is false for a node with no GPU resource at all (fgd's
// fragmentation calculation only applies to GPU nodes).
func fgdNodeState(node *nodeState) (fgd.NodeState, bool) {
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
		return fgd.NodeState{}, false
	}
	free := make([]int64, maxIndex+1)
	for i := range free {
		key := fmt.Sprintf("gpu-%d", i)
		free[i] = node.capacity[key] - node.allocated[key]
	}
	return fgd.NodeState{
		MilliCPUFree: node.capacity["cpu"] - node.allocated["cpu"],
		GPUFreeMilli: free,
	}, true
}

// parseTransitionLines parses recordText's lines (the header line, then one
// transition per line) into (header, transitions), sorted chronologically the
// way aggregate.py's parse_record+sort does (by (time, seq)): the record's
// write order already matches this, but sorting here makes
// buildFragmentationSeries not depend on that being true forever.
//
// Rewritten off a manual byte scan onto strings.Split (round1 review,
// maintainability Must): the old loop's emptiness check had an unreachable
// branch (the "for start <= len(recordText)" loop always runs at least once,
// so lineNo could never be 0 when that branch was tested), a sign the manual
// scan had grown harder to reason about than the hand it was dealt.
func parseTransitionLines(recordText string) (recordHeader, []transitionLine, error) {
	var header recordHeader
	if strings.TrimSpace(recordText) == "" {
		return header, nil, fmt.Errorf("fragrate: record is empty")
	}

	var lines []transitionLine
	sawHeader := false
	for i, raw := range strings.Split(recordText, "\n") {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		if !sawHeader {
			if err := json.Unmarshal([]byte(raw), &header); err != nil {
				return recordHeader{}, nil, fmt.Errorf("fragrate: header line is not valid JSON: %w", err)
			}
			sawHeader = true
			continue
		}
		var tr transitionLine
		if err := json.Unmarshal([]byte(raw), &tr); err != nil {
			return recordHeader{}, nil, fmt.Errorf("fragrate: line %d is not valid JSON: %w", i+1, err)
		}
		lines = append(lines, tr)
	}
	sort.SliceStable(lines, func(i, j int) bool { return lines[i].Seq < lines[j].Seq })
	return header, lines, nil
}

// parseResourceMap parses a transition's after/before resource map (JSON
// object of resource name -> quantity string) into milli-unit integers.
//
// A gpu-N key (gpuResourceKeyRE) is parsed as a bare integer that already *is*
// the milli-GPU amount (evaluator's pod.gpuAllocatedResourceOf and
// pod.NodeGPUCapacityOf both write it via strconv.Itoa, e.g. "500" or "1000",
// never a Kubernetes quantity suffix): round1 review, correctness Must. Every
// other key (e.g. "cpu") is a Kubernetes quantity string ("500m", "1Gi", ...,
// evaluator's resourceMapOf/capacityOf, which call quantity.String()), parsed
// via resource.ParseQuantity().MilliValue(). Treating a gpu-N value as a
// Kubernetes quantity too — the previous version of this function used one
// parse for every key — read "500" as 500 *cores*, a thousandfold error that
// made every GPU look permanently far too large to ever be the "too small to
// fit" GPU tooSmallGPUFreeMilli counts, collapsing the fragmentation rate to a
// constant that no longer reflects FGD's §3 definition.
//
// A malformed value is returned as an error, not swallowed (round1 review,
// correctness Must): every caller of this function already requires a
// resource map at that point in the record, so silently continuing with an
// empty map would let a malformed record's capacity/allocation go to 0
// without anyone being told, and still exit 0 with a wrong CSV.
func parseResourceMap(raw json.RawMessage) (map[string]int64, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var m map[string]string
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("not a resource map: %w", err)
	}
	out := make(map[string]int64, len(m))
	for k, v := range m {
		if gpuResourceKeyRE.MatchString(k) {
			milli, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("invalid GPU milli value %q for %s: %w", v, k, err)
			}
			out[k] = milli
			continue
		}
		q, err := resource.ParseQuantity(v)
		if err != nil {
			return nil, fmt.Errorf("invalid quantity %q for %s: %w", v, k, err)
		}
		out[k] = q.MilliValue()
	}
	return out, nil
}
