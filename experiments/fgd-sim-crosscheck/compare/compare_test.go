package compare

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"testing"
)

type fakeTask struct {
	id         string
	jobID      string
	node       string
	allocation map[string]string
	rejected   bool
	request    map[string]string
	group      string
}

func jsonl(t *testing.T, profile string, idPrefix string, timeOffset int, nodes map[string]map[string]string, tasks []fakeTask) string {
	t.Helper()
	var lines []any
	lines = append(lines, map[string]any{
		"evaluation_id": idPrefix + "-evaluation", "scenario_id": "scenario-x", "iteration": 0,
		"input":     map[string]any{"id": "small", "seed": "42"},
		"execution": map[string]any{"caller_commit": idPrefix},
		"scheduler": map[string]any{"kind": "kube-scheduler", "profile": profile},
	})
	seq := 0
	add := func(l map[string]any) {
		seq++
		l["seq"] = seq + timeOffset
		l["time"] = fmt.Sprintf("2000-01-01T00:00:%02dZ", seq+timeOffset)
		lines = append(lines, l)
	}
	names := make([]string, 0, len(nodes))
	for name := range nodes {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		capacity := map[string]any{}
		for k, v := range nodes[name] {
			capacity[k] = v
		}
		add(map[string]any{"operation": "register_node", "component_id": name, "state": "node_information", "after": true})
		add(map[string]any{"operation": "register_node", "component_id": name, "state": "available", "after": true})
		add(map[string]any{"operation": "register_node", "component_id": name, "state": "resource_capacity", "after": capacity})
		add(map[string]any{"operation": "register_node", "component_id": name, "state": "node_attribute", "after": map[string]any{"example.com/model": "P100"}})
	}
	for _, task := range tasks {
		instance := idPrefix + "-instance-" + task.id
		taskID := idPrefix + "-task-" + task.id
		request := task.request
		if request == nil {
			request = map[string]string{"cpu": "2", "memory": "8Gi"}
		}
		group := task.group
		if group == "" {
			group = "default"
		}
		add(map[string]any{
			"operation": "create_task", "component_id": instance, "task_id": taskID, "state": "instance_status", "after": "pending",
			"task_immutable": map[string]any{
				"owner": "", "group": group, "job_id": task.jobID, "priority": 0,
				"resource_request": request, "resource_limit": request,
			},
		})
		add(map[string]any{"operation": "create_task", "component_id": instance, "task_id": taskID, "state": "assigned_node"})
		if task.rejected {
			add(map[string]any{"operation": "reject", "component_id": instance, "task_id": taskID, "state": "instance_status", "before": "pending", "after": "rejected"})
			continue
		}
		add(map[string]any{"operation": "assign_node", "component_id": instance, "task_id": taskID, "state": "assigned_node", "after": task.node})
		add(map[string]any{"operation": "assign_node", "component_id": task.node, "task_id": taskID, "state": "allocated_resource", "state_key": instance, "after": task.allocation})
		add(map[string]any{"operation": "start", "component_id": instance, "task_id": taskID, "state": "instance_status", "before": "pending", "after": "running"})
	}
	var out bytes.Buffer
	for _, l := range lines {
		b, err := json.Marshal(l)
		if err != nil {
			t.Fatalf("failed to encode a line: %v", err)
		}
		out.Write(b)
		out.WriteByte('\n')
	}
	return out.String()
}

func parse(t *testing.T, s string) Record {
	t.Helper()
	r, err := Parse(strings.NewReader(s))
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	return r
}

var smallNodes = map[string]map[string]string{
	"0000-n0": {"cpu": "64", "gpu#0": "1000"},
	"0001-n1": {"cpu": "32", "gpu#0": "1000"},
}

func smallTasks() []fakeTask {
	return []fakeTask{
		{id: "a", jobID: "rs-a", node: "0000-n0", allocation: map[string]string{"cpu": "2", "gpu#0": "500", "memory": "8Gi"}},
		{id: "b", jobID: "reference-added-pods", node: "0001-n1", allocation: map[string]string{"cpu": "2", "gpu#0": "500", "memory": "8Gi"}},
		{id: "c", jobID: "rs-c", rejected: true},
	}
}

func TestCompare_CountsEveryNodeAndTaskAsMatchedWhenOnlyIdentifiersTimesAndSequenceNumbersDiffer(t *testing.T) {
	evaluator := parse(t, jsonl(t, "FGD", "ev", 0, smallNodes, smallTasks()))
	other := smallTasks()
	other[0].jobID, other[2].jobID = "another-replica-set", "yet-another"
	original := parse(t, jsonl(t, "FGD", "orig", 5, smallNodes, other))

	got := Compare(evaluator, original)

	if got.Compared != 5 || got.Matched != 5 || got.First != "" {
		t.Errorf("Compare = %+v, want 5 compared (2 nodes, 3 tasks), 5 matched and no mismatch", got)
	}
}

func TestCompare_ReportsTheFirstTaskWhoseNodeDiffers(t *testing.T) {
	evaluator := parse(t, jsonl(t, "FGD", "ev", 0, smallNodes, smallTasks()))
	other := smallTasks()
	other[1].node = "0000-n0"
	original := parse(t, jsonl(t, "FGD", "orig", 0, smallNodes, other))

	got := Compare(evaluator, original)

	if got.Matched != 4 || got.Compared != 5 {
		t.Errorf("Compare = %+v, want 4 of 5 matched", got)
	}
	for _, want := range []string{"task 1", "node", "0001-n1", "0000-n0"} {
		if !strings.Contains(got.First, want) {
			t.Errorf("first mismatch %q lacks %q", got.First, want)
		}
	}
}

func TestCompare_ReportsAGPUIndexDifferenceAsAnAllocationMismatch(t *testing.T) {
	evaluator := parse(t, jsonl(t, "FGD", "ev", 0, smallNodes, smallTasks()))
	other := smallTasks()
	other[0].allocation = map[string]string{"cpu": "2", "gpu#1": "500", "memory": "8Gi"}
	original := parse(t, jsonl(t, "FGD", "orig", 0, smallNodes, other))

	got := Compare(evaluator, original)

	if got.Matched != 4 || !strings.Contains(got.First, "task 0") || !strings.Contains(got.First, "allocation") {
		t.Errorf("Compare = %+v, want task 0's allocation reported", got)
	}
}

func TestCompare_ReportsATaskTheOneRejectedAndTheOtherRan(t *testing.T) {
	evaluator := parse(t, jsonl(t, "FGD", "ev", 0, smallNodes, smallTasks()))
	other := smallTasks()
	other[2] = fakeTask{id: "c", jobID: "rs-c", node: "0000-n0", allocation: map[string]string{"cpu": "2", "memory": "8Gi"}}
	original := parse(t, jsonl(t, "FGD", "orig", 0, smallNodes, other))

	got := Compare(evaluator, original)

	if got.Matched >= got.Compared || !strings.Contains(got.First, "task 2") || !strings.Contains(got.First, "rejected") {
		t.Errorf("Compare = %+v, want task 2 reported as rejected on one side", got)
	}
}

func TestCompare_ReportsAnAddedPodTreatedAsATracePod(t *testing.T) {
	evaluator := parse(t, jsonl(t, "FGD", "ev", 0, smallNodes, smallTasks()))
	other := smallTasks()
	other[1].jobID = "rs-b"
	original := parse(t, jsonl(t, "FGD", "orig", 0, smallNodes, other))

	got := Compare(evaluator, original)

	if got.Matched != 4 || !strings.Contains(got.First, "task 1") || !strings.Contains(got.First, "job") {
		t.Errorf("Compare = %+v, want task 1's job reported", got)
	}
}

func TestCompare_ReportsANodeOnlyOneSideHas(t *testing.T) {
	evaluator := parse(t, jsonl(t, "FGD", "ev", 0, smallNodes, smallTasks()))
	fewer := map[string]map[string]string{"0000-n0": smallNodes["0000-n0"]}
	original := parse(t, jsonl(t, "FGD", "orig", 0, fewer, smallTasks()))

	got := Compare(evaluator, original)

	if got.Matched >= got.Compared || !strings.Contains(got.First, "0001-n1") {
		t.Errorf("Compare = %+v, want node 0001-n1 reported as missing from one side", got)
	}
}

func TestCompare_ReportsADifferentNumberOfTasks(t *testing.T) {
	evaluator := parse(t, jsonl(t, "FGD", "ev", 0, smallNodes, smallTasks()))
	original := parse(t, jsonl(t, "FGD", "orig", 0, smallNodes, smallTasks()[:2]))

	got := Compare(evaluator, original)

	if got.Matched >= got.Compared || !strings.Contains(got.First, "3") || !strings.Contains(got.First, "2") {
		t.Errorf("Compare = %+v, want the task counts 3 and 2 reported", got)
	}
}

func TestParse_ReadsTheSchedulerProfileFromTheHeader(t *testing.T) {
	r := parse(t, jsonl(t, "FGD", "ev", 0, smallNodes, smallTasks()))

	if r.Profile != "FGD" {
		t.Errorf("Profile = %q, want FGD", r.Profile)
	}
}

func TestParse_RefusesARecordWithoutAHeader(t *testing.T) {
	_, err := Parse(strings.NewReader(`{"seq":1,"operation":"register_node"}` + "\n"))

	if err == nil {
		t.Error("Parse accepted a record whose first line is not a header, want an error")
	}
}

func TestParse_RefusesATransitionOfAnOperationTheComparisonDoesNotKnow(t *testing.T) {
	record := jsonl(t, "FGD", "ev", 0, smallNodes, smallTasks())
	record += `{"seq":99,"operation":"delete","component_id":"ev-instance-a","task_id":"ev-task-a","state":"instance_status","before":"running"}` + "\n"

	_, err := Parse(strings.NewReader(record))

	if err == nil || !strings.Contains(err.Error(), "delete") {
		t.Errorf("error = %v, want one naming the unknown operation delete", err)
	}
}

func TestParse_RefusesATransitionOfATaskThatWasNeverCreated(t *testing.T) {
	record := jsonl(t, "FGD", "ev", 0, smallNodes, smallTasks())
	record += `{"seq":99,"operation":"start","component_id":"ghost","task_id":"ghost-task","state":"instance_status","before":"pending","after":"running"}` + "\n"

	_, err := Parse(strings.NewReader(record))

	if err == nil || !strings.Contains(err.Error(), "ghost-task") {
		t.Errorf("error = %v, want one naming the task ghost-task that has no create_task", err)
	}
}

func TestCompare_ReportsATaskWhoseGroupIsAnotherPodsName(t *testing.T) {
	tasks := smallTasks()
	tasks[0].group, tasks[1].group, tasks[2].group = "pod-a", "pod-b", "pod-c"
	swapped := smallTasks()
	swapped[0].group, swapped[1].group, swapped[2].group = "pod-a", "pod-c", "pod-b"

	got := Compare(parse(t, jsonl(t, "FGD", "ev", 0, smallNodes, tasks)), parse(t, jsonl(t, "FGD", "orig", 0, smallNodes, swapped)))

	if got.Matched != 3 || !strings.Contains(got.First, "task 1") || !strings.Contains(got.First, "group") {
		t.Errorf("Compare = %+v, want task 1's group reported (pod-b against pod-c)", got)
	}
}
