// Package transitionlog reads a scheduler's transition record (JSONL): the header line,
// then one transition per line, in the order of their sequence numbers.
package transitionlog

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

type Line struct {
	Time          string          `json:"time"`
	Seq           int64           `json:"seq"`
	Operation     string          `json:"operation"`
	ComponentID   string          `json:"component_id"`
	TaskID        string          `json:"task_id"`
	State         string          `json:"state"`
	StateKey      string          `json:"state_key"`
	Before        json.RawMessage `json:"before"`
	After         json.RawMessage `json:"after"`
	TaskImmutable *TaskImmutable  `json:"task_immutable"`
}

type TaskImmutable struct {
	JobID           string                     `json:"job_id"`
	ResourceRequest map[string]string          `json:"resource_request"`
	RequestDetail   map[string]json.RawMessage `json:"request_detail"`
}

// Parse returns the transitions of a record, without its header, ordered by Seq.
func Parse(recordText string) ([]Line, error) {
	if strings.TrimSpace(recordText) == "" {
		return nil, fmt.Errorf("record is empty")
	}

	var lines []Line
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
		var tr Line
		if err := json.Unmarshal([]byte(raw), &tr); err != nil {
			return nil, fmt.Errorf("line %d is not valid JSON: %w", i+1, err)
		}
		lines = append(lines, tr)
	}
	sort.SliceStable(lines, func(i, j int) bool { return lines[i].Seq < lines[j].Seq })
	return lines, nil
}

// ParseResourceMap reads a map of resources into milli units: a GPU key (the share of
// that GPU, already in milli) as it is, anything else as a Kubernetes quantity.
func ParseResourceMap(raw json.RawMessage) (map[string]int64, error) {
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

func isGPUKey(name string) bool {
	kind, _, ok := adapter.ParseKey(name)
	return ok && kind == alibaba.Kind
}
