package original

import (
	"bytes"
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/experiments/fgd-sim-crosscheck/scenario"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

func smallEvents(t *testing.T) []definition.Event {
	t.Helper()
	read := func(name string) []byte {
		b, err := os.ReadFile("../testdata/openb_pod_list_small/" + name)
		if err != nil {
			t.Fatalf("failed to read the testdata: %v", err)
		}
		return b
	}
	events, err := scenario.Build(
		bytes.NewReader(read("openb_node_list_gpu_node.yaml")),
		bytes.NewReader(read("openb_pod_list_small.yaml")),
		scenario.Params{Seed: 42, Inflation: 1.3, Delta: time.Second},
	)
	if err != nil {
		t.Fatalf("failed to rebuild the input: %v", err)
	}
	return events
}

func readOriginal(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile("../testdata/original/fgd/" + name)
	if err != nil {
		t.Fatalf("failed to read the original's output: %v", err)
	}
	return string(b)
}

func convertWith(t *testing.T, log, snapshot string) ([]map[string]any, error) {
	t.Helper()
	lines, err := Convert(smallEvents(t), strings.NewReader(log), strings.NewReader(snapshot))
	if err != nil {
		return nil, err
	}
	out := make([]map[string]any, len(lines))
	for i, line := range lines {
		b, err := json.Marshal(line)
		if err != nil {
			t.Fatalf("failed to encode line %d: %v", i, err)
		}
		if err := json.Unmarshal(b, &out[i]); err != nil {
			t.Fatalf("failed to decode line %d: %v", i, err)
		}
	}
	return out, nil
}

func convertSmall(t *testing.T) []map[string]any {
	t.Helper()
	lines, err := convertWith(t, readOriginal(t, "log.txt"), readOriginal(t, "pod-snapshot.yaml"))
	if err != nil {
		t.Fatalf("Convert failed: %v", err)
	}
	if len(lines) == 0 {
		t.Fatal("Convert returned no lines")
	}
	return lines
}

func linesOfTask(lines []map[string]any, taskID string) []map[string]any {
	var out []map[string]any
	for _, l := range lines {
		if l["task_id"] == taskID {
			out = append(out, l)
		}
	}
	return out
}

func TestConvert_RegistersEachNodeWithItsCapacityAndLabels(t *testing.T) {
	lines := convertSmall(t)

	want := []map[string]any{
		{"operation": "register_node", "component_id": "0002-openb-node-0000", "state": "node_information", "after": true},
		{"operation": "register_node", "component_id": "0002-openb-node-0000", "state": "available", "after": true},
		{"operation": "register_node", "component_id": "0002-openb-node-0000", "state": "resource_capacity", "after": map[string]any{"cpu": "64", "gpu#0": "1000", "gpu#1": "1000", "memory": "256Gi", "pods": "1001"}},
		{"operation": "register_node", "component_id": "0002-openb-node-0000", "state": "node_attribute", "after": map[string]any{"alibabacloud.com/gpu-card-model": "P100", "example.com/model": "P100"}},
	}
	for i, w := range want {
		for k, v := range w {
			if !reflect.DeepEqual(lines[i][k], v) {
				t.Errorf("line %d %s = %v, want %v", i, k, lines[i][k], v)
			}
		}
	}
}

func TestConvert_WritesAPlacedPodAsCreateAssignAndStart(t *testing.T) {
	lines := convertSmall(t)

	task := linesOfTask(lines, "openb-pod-0025/openb-pod-0025")
	var ops []string
	for _, l := range task {
		ops = append(ops, l["operation"].(string))
	}
	if want := []string{"create_task", "create_task", "assign_node", "assign_node", "start"}; !reflect.DeepEqual(ops, want) {
		t.Fatalf("operations = %v, want %v", ops, want)
	}
	instance := task[0]["component_id"]
	wantImmutable := map[string]any{
		"owner": "", "group": "openb-pod-0025", "job_id": "openb-pod-0025/openb-pod-0025", "priority": float64(0),
		"resource_request": map[string]any{"cpu": "2", "memory": "8Gi"},
		"resource_limit":   map[string]any{"cpu": "2", "memory": "8Gi"},
		"request_detail":   map[string]any{"gpu": map[string]any{"shares": []any{"500"}}},
	}
	if !reflect.DeepEqual(task[0]["task_immutable"], wantImmutable) || task[0]["after"] != "pending" {
		t.Errorf("create_task = %v, want pending with %v", task[0], wantImmutable)
	}
	if task[2]["after"] != "0001-openb-node-0002" || task[2]["component_id"] != instance {
		t.Errorf("assign_node = %v, want the instance assigned to 0001-openb-node-0002", task[2])
	}
	alloc := task[3]
	if alloc["component_id"] != "0001-openb-node-0002" || alloc["state"] != "allocated_resource" || alloc["state_key"] != instance ||
		!reflect.DeepEqual(alloc["after"], map[string]any{"cpu": "2", "gpu#0": "500", "memory": "8Gi"}) {
		t.Errorf("allocated_resource = %v, want cpu 2, gpu#0 500, memory 8Gi on 0001-openb-node-0002", alloc)
	}
	if task[4]["before"] != "pending" || task[4]["after"] != "running" {
		t.Errorf("start = %v, want pending to running", task[4])
	}
}

func TestConvert_TakesTheGPUIndexesOfAMultiGPUPodFromTheSnapshot(t *testing.T) {
	lines := convertSmall(t)

	task := linesOfTask(lines, "openb-pod-0020/openb-pod-0020")
	if len(task) != 5 {
		t.Fatalf("lines of openb-pod-0020 = %d, want 5", len(task))
	}
	want := map[string]any{"cpu": "8", "gpu#2": "1000", "gpu#3": "1000", "memory": "32Gi"}
	if !reflect.DeepEqual(task[3]["after"], want) {
		t.Errorf("allocated_resource = %v, want %v", task[3]["after"], want)
	}
}

func TestConvert_WritesAPodTheOriginalFailedToScheduleAsReject(t *testing.T) {
	lines := convertSmall(t)

	task := linesOfTask(lines, "openb-pod-0019/openb-pod-0019")
	var ops []string
	for _, l := range task {
		ops = append(ops, l["operation"].(string))
	}
	if want := []string{"create_task", "create_task", "reject"}; !reflect.DeepEqual(ops, want) {
		t.Fatalf("operations = %v, want %v", ops, want)
	}
	if task[2]["before"] != "pending" || task[2]["after"] != "rejected" || task[2]["state"] != "instance_status" {
		t.Errorf("reject = %v, want instance_status pending to rejected", task[2])
	}
}

func TestConvert_GivesAPodTheSimulatorAddedTheAddedJobAndOthersTheirOwn(t *testing.T) {
	lines := convertSmall(t)

	added := linesOfTask(lines, "openb-pod-0023-tuned-0/openb-pod-0023-tuned-0")[0]["task_immutable"].(map[string]any)["job_id"]
	own := linesOfTask(lines, "openb-pod-0025/openb-pod-0025")[0]["task_immutable"].(map[string]any)["job_id"]
	if want := "openb-pod-0023-tuned-0/added-pods"; added != want {
		t.Errorf("job_id of a tuned pod = %v, want %s", added, want)
	}
	if want := "openb-pod-0025/openb-pod-0025"; own != want {
		t.Errorf("job_id of a trace pod = %v, want its own %s", own, want)
	}
}

func TestConvert_NumbersLinesFromOneAndSpacesPodsByTheSubmissionInterval(t *testing.T) {
	lines := convertSmall(t)

	for i, l := range lines {
		if l["seq"] != float64(i+1) {
			t.Fatalf("line %d seq = %v, want %d", i, l["seq"], i+1)
		}
	}
	at := func(taskID string) time.Time {
		ts, err := time.Parse(time.RFC3339Nano, linesOfTask(lines, taskID)[0]["time"].(string))
		if err != nil {
			t.Fatalf("failed to parse time: %v", err)
		}
		return ts
	}
	if got := at("openb-pod-0004/openb-pod-0004").Sub(at("openb-pod-0025/openb-pod-0025")); got != time.Second {
		t.Errorf("time between the first two pods = %v, want 1s", got)
	}
}

func TestConvert_RefusesALogWhosePodOrderDiffersFromTheRebuiltInput(t *testing.T) {
	log := strings.Replace(readOriginal(t, "log.txt"), "[0] attempt to create pod(paib-gpu/openb-pod-0025)", "[0] attempt to create pod(paib-gpu/openb-pod-0004)", 1)

	_, err := convertWith(t, log, readOriginal(t, "pod-snapshot.yaml"))

	if err == nil || !strings.Contains(err.Error(), "openb-pod-0025") || !strings.Contains(err.Error(), "openb-pod-0004") {
		t.Errorf("error = %v, want one naming both the rebuilt pod openb-pod-0025 and the logged openb-pod-0004", err)
	}
}

func TestConvert_RefusesAPlacementOnANodeTheRebuiltInputDoesNotHave(t *testing.T) {
	log := strings.Replace(readOriginal(t, "log.txt"), "is scheduled to node(0001-openb-node-0002)", "is scheduled to node(9999-openb-node-0002)", 1)

	_, err := convertWith(t, log, readOriginal(t, "pod-snapshot.yaml"))

	if err == nil || !strings.Contains(err.Error(), "9999-openb-node-0002") {
		t.Errorf("error = %v, want one naming the unknown node 9999-openb-node-0002", err)
	}
}

func TestConvert_RefusesALogThatStopsBeforeEveryPodWasTried(t *testing.T) {
	log := readOriginal(t, "log.txt")
	cut := strings.Index(log, "[10] attempt to create")

	_, err := convertWith(t, log[:cut], readOriginal(t, "pod-snapshot.yaml"))

	if err == nil {
		t.Error("Convert accepted a log that ends at the 10th pod, want an error: the later pods have no outcome")
	}
}

func TestConvert_RefusesAGPUPodMissingFromTheSnapshot(t *testing.T) {
	_, err := convertWith(t, readOriginal(t, "log.txt"), "")

	if err == nil || !strings.Contains(err.Error(), "openb-pod-0025") {
		t.Errorf("error = %v, want one naming openb-pod-0025, a scheduled GPU pod the snapshot lacks", err)
	}
}
