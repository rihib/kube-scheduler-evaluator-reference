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

// repoRoot is this repository's root, resolved before any test changes directory.
var repoRoot = func() string {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		panic(err)
	}
	return root
}()

// runScenario runs the named scenario once with kube-scheduler's default profile, with
// the record in a temporary directory, and returns the lines of the record after its
// header. No metrics destination is given.
func runScenario(t *testing.T, scenario string) []map[string]any {
	t.Helper()
	return runScenarioWith(t, scenario, "default")
}

// runScenarioWith is runScenario with the scheduler named by schedulers.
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

// runScenarioInto runs the named scenario once with the scheduler named by schedulers and
// returns the temporary directory its record was written to.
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

// サービスのシナリオは、run が失敗せずに最後まで進み、記録では、そのインスタンスが
// 置かれてから 100 秒後に「完了」ではなく「削除」で終わる。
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

// 消さないサービスのシナリオは、run が失敗せずに終わり、そのインスタンスの最後の状態は
// 「動いている」のまま（完了も削除も記録されない）。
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

// ジョブのシナリオは、2 つのタスクの job_id が同じ（持ち主の uid）で、task_id は別になる。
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
	if jobIDs[0] != jobOwnerUID || jobIDs[1] != jobOwnerUID {
		t.Errorf("job_ids = %v, want both %q", jobIDs, jobOwnerUID)
	}
	if taskIDs[0] == taskIDs[1] {
		t.Errorf("task_ids = %v, want different ones", taskIDs)
	}
}

// 2 種類のデバイスのシナリオを、Alibaba の形と違う 2 つのアダプターを渡して Tetris で
// 流すと、run が最後まで進み、記録のノードの容量と Pod の割当に gpu#… と fpga#… の
// 両方のキーが、タスクの作成の行の request_detail に 2 種類の要求が出る。Tetris も
// evaluator も、デバイスの書き方を知らない。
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

// The record of the devices scenario, whose nodes and Pods have two kinds of devices, is read
// by the aggregation as it is: the keys and the request detail of the second kind are no
// reason for it to fail, and the run gets its column in the report.
func TestRun_DevicesRecordCanBeAggregated(t *testing.T) {
	recordsDir := runScenarioInto(t, "devices", "tetris")
	reportDir := t.TempDir()

	// aggregate.py is a script with inline dependencies that uv resolves. Without uv this
	// check would silently vanish, so the test fails instead of skipping.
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

// 配置の制約のシナリオを、制約を見るスケジューラで流すと、run が最後まで進み、
// 記録では Pod が zone=a のノードに置かれて完了する。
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

// 制約を無視して zone=b に置くスケジューラは、その決定を適用せずに run が失敗する
// （どの Pod のどの制約を破ったかは evaluator のログに出る。Apply の文面は単体テストで確かめる）。
// 制約を破る配置は記録に入らない。
func TestRun_ConstraintViolatedByTheSchedulerThatIgnoresItFailsTheRun(t *testing.T) {
	gitrepo.Init(t)
	outDir := t.TempDir()
	var stderr bytes.Buffer

	code := run([]string{"--scenario=constraint", "--schedulers=zone-blind", "--iterations=1", "--out=" + outDir}, &stderr)

	if code == 0 {
		t.Fatalf("exit code = 0, want a failure (stderr: %s)", stderr.String())
	}
	// The run must have started and been stopped by the refused decision, not by an
	// unknown scheduler or scenario (those exit with 2 before any record exists).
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
