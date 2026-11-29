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
func buildFragmentationSeries(recordText string, requests []fgd.Request) ([]seriesRow, error) {
	lines, err := parseTransitionLines(recordText)
	if err != nil {
		return nil, err
	}
	dist := fgd.BuildDistribution(requests)

	nodes := map[string]*nodeState{}
	// instanceTask maps a Pod instance to its task, and taskRequest maps a
	// task to the fgd.Request it was matched to (by create_task occurrence
	// order, against requests). pendingInstances holds every instance whose
	// status is "pending" right now.
	instanceTask := map[string]string{}
	taskRequest := map[string]fgd.Request{}
	pendingInstances := map[string]bool{}
	requestIdx := 0

	nodeOf := func(id string) *nodeState {
		n, ok := nodes[id]
		if !ok {
			n = &nodeState{capacity: map[string]int64{}, allocated: map[string]int64{}}
			nodes[id] = n
		}
		return n
	}

	var rows []seriesRow
	i, n := 0, len(lines)
	for i < n {
		t := lines[i].Time
		j := i
		for j < n && lines[j].Time == t {
			tr := lines[j]
			switch tr.Operation {
			case "register_node":
				if tr.State == "resource_capacity" {
					m, err := parseMilliMap(tr.After)
					if err != nil {
						return nil, fmt.Errorf("fragrate: node %s: %w", tr.ComponentID, err)
					}
					nodeOf(tr.ComponentID).capacity = m
				}
			case "deregister_node":
				delete(nodes, tr.ComponentID)
			case "create_task":
				if tr.State == "instance_status" {
					instanceTask[tr.ComponentID] = tr.TaskID
					pendingInstances[tr.ComponentID] = true
					if _, ok := taskRequest[tr.TaskID]; !ok {
						if requestIdx >= len(requests) {
							return nil, fmt.Errorf("fragrate: more create_task transitions than requests (%d)", len(requests))
						}
						taskRequest[tr.TaskID] = requests[requestIdx]
						requestIdx++
					}
				}
			case "assign_node":
				if tr.State == "allocated_resource" {
					m, err := parseMilliMap(tr.After)
					if err != nil {
						return nil, fmt.Errorf("fragrate: node %s: %w", tr.ComponentID, err)
					}
					node := nodeOf(tr.ComponentID)
					for k, v := range m {
						node.allocated[k] += v
					}
				}
			case "start":
				delete(pendingInstances, tr.ComponentID)
			case "complete", "delete":
				delete(pendingInstances, tr.ComponentID)
			case "release":
				// release's before carries the amount being freed (after is always
				// null): the instance that held it is gone, so its allocation must
				// be subtracted from the node, the same as record.go's own release
				// (aggregate.py's _World._apply_release does the Python-side
				// equivalent).
				m, err := parseMilliMap(tr.Before)
				if err != nil {
					return nil, fmt.Errorf("fragrate: node %s: %w", tr.ComponentID, err)
				}
				node := nodeOf(tr.ComponentID)
				for k, v := range m {
					node.allocated[k] -= v
				}
			}
			j++
		}
		rows = append(rows, buildRow(t, nodes, dist, instanceTask, taskRequest, pendingInstances))
		i = j
	}
	return rows, nil
}

func buildRow(
	t string,
	nodes map[string]*nodeState,
	dist fgd.Distribution,
	instanceTask map[string]string,
	taskRequest map[string]fgd.Request,
	pendingInstances map[string]bool,
) seriesRow {
	var fragAmount, gpuFree int64
	for _, node := range nodes {
		state, ok := fgdNodeState(node)
		if !ok {
			continue
		}
		fragAmount += int64(fgd.FragmentationAmount(state, dist))
		for _, free := range state.GPUFreeMilli {
			gpuFree += free
		}
	}

	var pendingGPU int64
	for instance := range pendingInstances {
		task := instanceTask[instance]
		req, ok := taskRequest[task]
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
// transition per line) into transitionLine, sorted chronologically the way
// aggregate.py's parse_record+sort does (by (time, seq)): the record's write
// order already matches this, but sorting here makes buildFragmentationSeries
// not depend on that being true forever.
func parseTransitionLines(recordText string) ([]transitionLine, error) {
	var lines []transitionLine
	start := 0
	lineNo := 0
	for start <= len(recordText) {
		end := start
		for end < len(recordText) && recordText[end] != '\n' {
			end++
		}
		raw := recordText[start:end]
		lineNo++
		if len(raw) > 0 {
			if lineNo == 1 {
				// The header line: not a transition, only validated as JSON.
				var header map[string]any
				if err := json.Unmarshal([]byte(raw), &header); err != nil {
					return nil, fmt.Errorf("fragrate: header line is not valid JSON: %w", err)
				}
			} else {
				var tr transitionLine
				if err := json.Unmarshal([]byte(raw), &tr); err != nil {
					return nil, fmt.Errorf("fragrate: line %d is not valid JSON: %w", lineNo, err)
				}
				lines = append(lines, tr)
			}
		}
		if end >= len(recordText) {
			break
		}
		start = end + 1
	}
	if lineNo == 0 || (lineNo == 1 && len(lines) == 0 && len(recordText) == 0) {
		return nil, fmt.Errorf("fragrate: record is empty")
	}
	sort.SliceStable(lines, func(i, j int) bool { return lines[i].Seq < lines[j].Seq })
	return lines, nil
}

// parseMilliMap parses a transition's after/before resource map (JSON object
// of quantity strings, e.g. {"cpu": "500m", "gpu-0": "1"}) into milli-unit
// integers.
func parseMilliMap(raw json.RawMessage) (map[string]int64, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var m map[string]string
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, nil //nolint:nilerr // not a resource map (e.g. a plain string/null); callers that need one handle its absence themselves.
	}
	out := make(map[string]int64, len(m))
	for k, v := range m {
		q, err := resource.ParseQuantity(v)
		if err != nil {
			return nil, fmt.Errorf("invalid quantity %q for %s: %w", v, k, err)
		}
		out[k] = q.MilliValue()
	}
	return out, nil
}
