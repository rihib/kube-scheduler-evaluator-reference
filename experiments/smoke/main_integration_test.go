//go:build integration

package main

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/internal/gitrepo"
)

var repoRoot = func() string {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		panic(err)
	}
	return root
}()

func runScenario(t *testing.T, scenario string) []map[string]any {
	t.Helper()
	return runScenarioWith(t, scenario, "default")
}

func runScenarioWith(t *testing.T, scenario, schedulers string) []map[string]any {
	t.Helper()
	outDir := runScenarioInto(t, scenario, schedulers)

	entries, err := os.ReadDir(outDir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("want exactly one record file in %s, got %v (err: %v)", outDir, entries, err)
	}
	data, err := os.ReadFile(filepath.Join(outDir, entries[0].Name()))
	if err != nil {
		t.Fatalf("failed to read the record: %v", err)
	}
	var lines []map[string]any
	for _, raw := range strings.Split(strings.TrimSpace(string(data)), "\n")[1:] {
		var line map[string]any
		if err := json.Unmarshal([]byte(raw), &line); err != nil {
			t.Fatalf("record line %q is not valid JSON: %v", raw, err)
		}
		lines = append(lines, line)
	}
	return lines
}

func runScenarioInto(t *testing.T, scenario, schedulers string) string {
	t.Helper()
	gitrepo.Init(t)
	outDir := t.TempDir()

	var stderr bytes.Buffer
	code := run([]string{
		"--scenario=" + scenario,
		"--schedulers=" + schedulers,
		"--iterations=1",
		"--out=" + outDir,
	}, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	return outDir
}

func transitions(lines []map[string]any, operation string) []map[string]any {
	var out []map[string]any
	for _, l := range lines {
		if l["operation"] == operation {
			out = append(out, l)
		}
	}
	return out
}

func timeOf(t *testing.T, line map[string]any) time.Time {
	t.Helper()
	s, _ := line["time"].(string)
	parsed, err := time.Parse("2006-01-02T15:04:05.000000000Z07:00", s)
	if err != nil {
		t.Fatalf("time of %v: %v", line, err)
	}
	return parsed
}

func TestRun_ServiceEndsWithDeleteNotComplete(t *testing.T) {
	lines := runScenario(t, "service")

	starts, deletes := transitions(lines, "start"), transitions(lines, "delete")
	if len(starts) != 1 || len(deletes) == 0 {
		t.Fatalf("start records = %v, delete records = %v, want one start and a delete", starts, deletes)
	}
	if got := timeOf(t, deletes[0]).Sub(timeOf(t, starts[0])); got != 100*time.Second {
		t.Errorf("deleted %v after it started, want 100s", got)
	}
	if got := transitions(lines, "complete"); len(got) != 0 {
		t.Errorf("complete records = %v, want none", got)
	}
}

func TestRun_UnfinishedServiceStaysRunning(t *testing.T) {
	lines := runScenario(t, "unfinished-service")

	if got := transitions(lines, "start"); len(got) != 1 {
		t.Fatalf("start records = %v, want one", got)
	}
	for _, op := range []string{"complete", "delete"} {
		if got := transitions(lines, op); len(got) != 0 {
			t.Errorf("%s records = %v, want none: the service is still running", op, got)
		}
	}
}

func TestRun_JobTasksShareTheJobID(t *testing.T) {
	lines := runScenario(t, "job")

	var jobIDs, taskIDs []any
	for _, l := range transitions(lines, "create_task") {
		if imm, ok := l["task_immutable"].(map[string]any); ok {
			jobIDs = append(jobIDs, imm["job_id"])
			taskIDs = append(taskIDs, l["task_id"])
		}
	}
	if len(jobIDs) != 2 {
		t.Fatalf("tasks created = %d, want 2", len(jobIDs))
	}
	if want := "default/smoke-job"; jobIDs[0] != want || jobIDs[1] != want {
		t.Errorf("job_ids = %v, want both %q", jobIDs, want)
	}
	if taskIDs[0] == taskIDs[1] {
		t.Errorf("task_ids = %v, want different ones", taskIDs)
	}
}

func TestRun_DevicesRecordsTheKeysAndTheRequestsOfBothKinds(t *testing.T) {
	lines := runScenarioWith(t, "devices", "tetris")

	var capacity, allocated map[string]any
	for _, l := range lines {
		after, _ := l["after"].(map[string]any)
		switch {
		case l["operation"] == "register_node" && l["state"] == "resource_capacity":
			capacity = after
		case l["operation"] == "assign_node" && l["state"] == "allocated_resource" && allocated == nil:
			allocated = after
		}
	}
	for _, key := range []string{"gpu#0", "gpu#1", "fpga#0", "fpga#1"} {
		if capacity[key] != "1" {
			t.Errorf("node capacity = %v, want %s: 1", capacity, key)
		}
	}
	if allocated["gpu#0"] != "1" || allocated["fpga#0"] != "1" {
		t.Errorf("the first Pod's allocation = %v, want gpu#0 and fpga#0 of 1 each", allocated)
	}
	var tasks int
	for _, l := range transitions(lines, "create_task") {
		imm, ok := l["task_immutable"].(map[string]any)
		if !ok {
			continue
		}
		tasks++
		detail, _ := imm["request_detail"].(map[string]any)
		if detail["gpu"] != float64(1) || detail["fpga"] != float64(1) {
			t.Errorf("request_detail = %v, want one gpu and one fpga", detail)
		}
	}
	if tasks != 3 {
		t.Errorf("tasks created = %d, want 3", tasks)
	}
	if got := transitions(lines, "complete"); len(got) != tasks {
		t.Errorf("complete records = %d, want one for each of the %d tasks", len(got), tasks)
	}
}

func TestRun_DevicesRecordCanBeAggregated(t *testing.T) {
	recordsDir := runScenarioInto(t, "devices", "tetris")
	reportDir := t.TempDir()

	aggregate := filepath.Join(repoRoot, "aggregate", "aggregate.py")
	cmd := exec.Command("uv", "run", aggregate, "--records-dir="+recordsDir, "--output-dir="+reportDir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("aggregate.py could not read the record of the devices scenario: %v (output: %s)", err, out)
	}

	report, err := os.ReadFile(filepath.Join(reportDir, "report.md"))
	if err != nil {
		t.Fatalf("failed to read the report: %v", err)
	}
	if !strings.Contains(string(report), "Tetris #0") {
		t.Errorf("the report has no column for the run:\n%s", report)
	}
}

func TestRun_ConstraintPlacedOnTheMatchingNodeByTheSchedulerThatReadsIt(t *testing.T) {
	lines := runScenarioWith(t, "constraint", "zone-aware")

	var assigned []map[string]any
	for _, l := range lines {
		if l["operation"] == "assign_node" && l["state"] == "assigned_node" {
			assigned = append(assigned, l)
		}
	}
	if len(assigned) != 1 || assigned[0]["after"] != "smoke-node-a" {
		t.Errorf("assign_node records = %v, want one Pod assigned to smoke-node-a", assigned)
	}
	if got := transitions(lines, "complete"); len(got) != 1 {
		t.Errorf("complete records = %d, want 1", len(got))
	}
}

func TestRun_ConstraintViolatedByTheSchedulerThatIgnoresItFailsTheRun(t *testing.T) {
	gitrepo.Init(t)
	outDir := t.TempDir()
	var stderr bytes.Buffer

	code := run([]string{"--scenario=constraint", "--schedulers=zone-blind", "--iterations=1", "--out=" + outDir}, &stderr)

	if code == 0 {
		t.Fatalf("exit code = 0, want a failure (stderr: %s)", stderr.String())
	}
	if code == 2 || !strings.Contains(stderr.String(), "Zone-blind") {
		t.Errorf("exit code = %d, stderr = %q, want the Zone-blind run to have started and failed", code, stderr.String())
	}
	entries, err := os.ReadDir(outDir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("want exactly one record file in %s, got %v (err: %v)", outDir, entries, err)
	}
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(outDir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(data), `"operation":"create_task"`) {
			t.Errorf("the record %s has no Pod created, so the refusal was not tested:\n%s", e.Name(), data)
		}
		for _, op := range []string{`"operation":"assign_node"`, `"operation":"start"`} {
			if strings.Contains(string(data), op) {
				t.Errorf("the record %s has %s although the decision was refused:\n%s", e.Name(), op, data)
			}
		}
	}
}
