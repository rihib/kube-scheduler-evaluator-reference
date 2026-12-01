//go:build integration

package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/internal/gitrepo"
)

// runScenario runs the named scenario once with kube-scheduler's default profile, with
// the record in a temporary directory, and returns the lines of the record after its
// header. No metrics destination is given.
func runScenario(t *testing.T, scenario string) []map[string]any {
	t.Helper()
	gitrepo.Init(t)
	outDir := t.TempDir()

	var stderr bytes.Buffer
	code := run([]string{
		"--scenario=" + scenario,
		"--iterations=1",
		"--out=" + outDir,
	}, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}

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
