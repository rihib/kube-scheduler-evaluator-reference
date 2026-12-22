package compare

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sort"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
)

type Record struct {
	Profile string
	nodes   map[string]map[string]any
	tasks   []map[string]any
}

type Result struct {
	Compared int
	Matched  int
	First    string
}

type line struct {
	Operation     string         `json:"operation"`
	ComponentID   string         `json:"component_id"`
	TaskID        string         `json:"task_id"`
	State         string         `json:"state"`
	After         any            `json:"after"`
	TaskImmutable map[string]any `json:"task_immutable"`
}

type header struct {
	EvaluationID string `json:"evaluation_id"`
	Scheduler    struct {
		Profile string `json:"profile"`
	} `json:"scheduler"`
}

func Parse(r io.Reader) (Record, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 64*1024*1024)
	rec := Record{nodes: map[string]map[string]any{}}
	taskIndex := map[string]int{}
	first := true
	for n := 1; scanner.Scan(); n++ {
		raw := scanner.Bytes()
		if first {
			first = false
			var h header
			if err := json.Unmarshal(raw, &h); err != nil {
				return Record{}, fmt.Errorf("compare.Parse: line 1: %w", err)
			}
			if h.EvaluationID == "" || h.Scheduler.Profile == "" {
				return Record{}, errors.New("compare.Parse: the first line is not a record header (it has no evaluation_id or scheduler.profile)")
			}
			rec.Profile = h.Scheduler.Profile
			continue
		}
		var l line
		if err := json.Unmarshal(raw, &l); err != nil {
			return Record{}, fmt.Errorf("compare.Parse: line %d: %w", n, err)
		}
		if err := rec.add(l, taskIndex); err != nil {
			return Record{}, fmt.Errorf("compare.Parse: line %d: %w", n, err)
		}
	}
	if err := scanner.Err(); err != nil {
		return Record{}, fmt.Errorf("compare.Parse: %w", err)
	}
	if first {
		return Record{}, errors.New("compare.Parse: the record is empty")
	}
	return rec, nil
}

func (rec *Record) add(l line, taskIndex map[string]int) error {
	if l.Operation == "register_node" {
		if rec.nodes[l.ComponentID] == nil {
			rec.nodes[l.ComponentID] = map[string]any{}
		}
		rec.nodes[l.ComponentID][l.State] = l.After
		return nil
	}
	if l.Operation == "create_task" && l.State == "instance_status" {
		taskIndex[l.TaskID] = len(rec.tasks)
		rec.tasks = append(rec.tasks, taskFields(l.TaskImmutable))
		return nil
	}
	i, ok := taskIndex[l.TaskID]
	if !ok {
		return fmt.Errorf("operation %s of task %q, which has no create_task before it", l.Operation, l.TaskID)
	}
	switch {
	case l.Operation == "create_task" && l.State == "assigned_node":
	case l.Operation == "assign_node" && l.State == "assigned_node":
		rec.tasks[i]["node"] = l.After
	case l.Operation == "assign_node" && l.State == "allocated_resource":
		rec.tasks[i]["allocation"] = l.After
	case l.Operation == "start" || l.Operation == "reject":
		rec.tasks[i]["final"] = l.After
	default:
		return fmt.Errorf("operation %s on state %s is not one this comparison knows", l.Operation, l.State)
	}
	return nil
}

func taskFields(immutable map[string]any) map[string]any {
	fields := map[string]any{"final": "pending"}
	for k, v := range immutable {
		if k != "job_id" {
			fields[k] = v
			continue
		}
		fields["job"] = "trace"
		if v == string(alibaba.AddedJobUID) {
			fields["job"] = "added"
		}
	}
	return fields
}

var leadingFields = []string{"final", "node", "allocation"}

func Compare(evaluator, original Record) Result {
	var res Result
	note := func(matched bool, first string) {
		res.Compared++
		if matched {
			res.Matched++
		} else if res.First == "" {
			res.First = first
		}
	}

	for _, name := range nodeNames(evaluator, original) {
		e, o := evaluator.nodes[name], original.nodes[name]
		switch {
		case e == nil:
			note(false, fmt.Sprintf("node %s: only in the original", name))
		case o == nil:
			note(false, fmt.Sprintf("node %s: only in the evaluator's record", name))
		default:
			field, differs := firstDifference(e, o)
			note(!differs, fmt.Sprintf("node %s: %s", name, field))
		}
	}
	shared := min(len(evaluator.tasks), len(original.tasks))
	for i := range shared {
		field, differs := firstDifference(evaluator.tasks[i], original.tasks[i])
		note(!differs, fmt.Sprintf("task %d: %s", i, field))
	}
	for i := shared; i < max(len(evaluator.tasks), len(original.tasks)); i++ {
		note(false, fmt.Sprintf("task count: the evaluator's record has %d tasks, the original %d", len(evaluator.tasks), len(original.tasks)))
	}
	return res
}

func nodeNames(a, b Record) []string {
	seen := map[string]bool{}
	var names []string
	for _, rec := range []Record{a, b} {
		for name := range rec.nodes {
			if !seen[name] {
				seen[name] = true
				names = append(names, name)
			}
		}
	}
	sort.Strings(names)
	return names
}

func firstDifference(evaluator, original map[string]any) (string, bool) {
	seen := map[string]bool{}
	var fields []string
	for _, f := range leadingFields {
		seen[f] = true
		fields = append(fields, f)
	}
	var rest []string
	for _, m := range []map[string]any{evaluator, original} {
		for f := range m {
			if !seen[f] {
				seen[f] = true
				rest = append(rest, f)
			}
		}
	}
	sort.Strings(rest)
	for _, f := range append(fields, rest...) {
		if !reflect.DeepEqual(evaluator[f], original[f]) {
			return fmt.Sprintf("%s: evaluator %s, original %s", f, encode(evaluator[f]), encode(original[f])), true
		}
	}
	return "", false
}

func encode(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprintf("%v", v)
	}
	return string(b)
}
