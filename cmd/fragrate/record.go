// This file holds the shape of the transition record fragrate reads: one
// header line and one JSON transition per line, as evaluator's
// internal/record writes them, plus the two parsers that turn that text into
// typed values. Both the confirmation of the input version (validate.go) and
// the replay that builds the series (series.go) read the record through this
// file.

package main

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
)

// transitionLine is the subset of evaluator's own record.Transition this command reads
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
	// TaskImmutable is carried by the create_task/instance_status transition
	// only (evaluator's record.Manager.CreateTask; Recreate deliberately
	// passes nil), and is what confirms --pods against the record — see
	// confirmRequestAgainstRecord.
	TaskImmutable *taskImmutableLine `json:"task_immutable"`
}

// taskImmutableLine is the part of evaluator's own record.TaskImmutable this command
// reads: the task's own resource request, as the Pod's container resources
// gave it (aggregate.py's Transition reads the same field for its own
// metrics).
type taskImmutableLine struct {
	ResourceRequest map[string]string `json:"resource_request"`
}

// gpuResourceKeyRE matches a node's per-GPU resource_capacity/allocated_resource
// key (decisions.md "遷移の記録のallocated_resourceには、GPU1枚ごとの値を残す";
// evaluator's prependreactor.go writes these as "gpu-0", "gpu-1", ...).
var gpuResourceKeyRE = regexp.MustCompile(`^gpu-(\d+)$`)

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
		return header, nil, fmt.Errorf("record is empty")
	}

	var lines []transitionLine
	sawHeader := false
	for i, raw := range strings.Split(recordText, "\n") {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		if !sawHeader {
			if err := json.Unmarshal([]byte(raw), &header); err != nil {
				return recordHeader{}, nil, fmt.Errorf("header line is not valid JSON: %w", err)
			}
			sawHeader = true
			continue
		}
		var tr transitionLine
		if err := json.Unmarshal([]byte(raw), &tr); err != nil {
			return recordHeader{}, nil, fmt.Errorf("line %d is not valid JSON: %w", i+1, err)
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
