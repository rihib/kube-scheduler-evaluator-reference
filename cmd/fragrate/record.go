// This file holds the shape of the transition record fragrate reads: one header line and
// one JSON transition per line, as the evaluator writes them, and the parsers that turn
// that text into typed values. The measurement needs nothing else: the record carries the
// nodes, the labels of each node, and the request of each task.

package main

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"k8s.io/apimachinery/pkg/api/resource"
)

// transitionLine is the part of one line of the record body this command reads (the
// aggregation in aggregate/aggregate.py reads the same fields).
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
	// TaskImmutable is carried by the line that creates a task only: it is where the
	// request of a task, the part of it that no later line repeats, is written.
	TaskImmutable *taskImmutableLine `json:"task_immutable"`
}

// taskImmutableLine is the part of a task's immutable state this command reads: what the
// Pod's containers request, and the fine-grained shape of the request each adapter read
// from the Pod, by the kind of the adapter.
type taskImmutableLine struct {
	ResourceRequest map[string]string          `json:"resource_request"`
	RequestDetail   map[string]json.RawMessage `json:"request_detail"`
}

// parseTransitionLines parses the lines of recordText (the header line, then one
// transition per line) into the transitions in the order they were written. The header
// line must be JSON but says nothing the series needs.
func parseTransitionLines(recordText string) ([]transitionLine, error) {
	if strings.TrimSpace(recordText) == "" {
		return nil, fmt.Errorf("record is empty")
	}

	var lines []transitionLine
	sawHeader := false
	for i, raw := range strings.Split(recordText, "\n") {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		if !sawHeader {
			var header map[string]json.RawMessage
			if err := json.Unmarshal([]byte(raw), &header); err != nil {
				return nil, fmt.Errorf("header line is not valid JSON: %w", err)
			}
			sawHeader = true
			continue
		}
		var tr transitionLine
		if err := json.Unmarshal([]byte(raw), &tr); err != nil {
			return nil, fmt.Errorf("line %d is not valid JSON: %w", i+1, err)
		}
		lines = append(lines, tr)
	}
	sort.SliceStable(lines, func(i, j int) bool { return lines[i].Seq < lines[j].Seq })
	return lines, nil
}

// parseResourceMap parses a transition's after/before resource map (a JSON object of
// resource name to quantity string) into milli-unit integers.
//
// The value of a GPU key is a bare integer that already is the milli-GPU share the adapter
// counts in ("500", never a Kubernetes quantity). Reading it as a quantity would take "500"
// for 500 whole GPUs, a thousandfold error. Every other key is a Kubernetes quantity ("500m",
// "1Gi").
//
// A malformed value is an error: a capacity or allocation that silently became 0 would put
// a wrong number in every later row of the series.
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
		if isGPUKey(k) {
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

// isGPUKey reports whether name is the key of one GPU (the keys of the Alibaba adapter).
func isGPUKey(name string) bool {
	kind, _, ok := adapter.ParseKey(name)
	return ok && kind == alibaba.Kind
}
