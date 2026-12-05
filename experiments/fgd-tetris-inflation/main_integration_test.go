//go:build integration

package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator-reference/internal/gitrepo"
	"github.com/pfnet/kube-scheduler-evaluator-reference/internal/recordheader"
)

var repoRoot = func() string {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		panic(err)
	}
	return root
}()

func TestRun_WritesOneRecordPerSchedulerThatFragrateAndAggregateTurnIntoAReport(t *testing.T) {
	gitrepo.Init(t)
	nodesPath := writeTempCSV(t, "nodes.csv", runTestNodesCSV)
	podsPath := writeTempCSV(t, runTestPodsFile, runTestPodsCSV)
	recordsDir := t.TempDir()
	seriesDir := t.TempDir()
	reportDir := t.TempDir()

	var stderr bytes.Buffer
	code := run([]string{"--nodes=" + nodesPath, "--pods=" + podsPath, "--out=" + recordsDir}, &stderr, nil, nil)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	entries, err := os.ReadDir(recordsDir)
	if err != nil {
		t.Fatalf("failed to read output dir: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("record file count = %d, want 2 (one per scheduler): %v", len(entries), entries)
	}

	profiles := map[string]bool{}
	fragrate := filepath.Join(t.TempDir(), "fragrate")
	build := exec.Command("go", "build", "-o", fragrate, "./cmd/fragrate")
	build.Dir = repoRoot
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("failed to build fragrate: %v (output: %s)", err, out)
	}
	for _, e := range entries {
		recordPath := filepath.Join(recordsDir, e.Name())
		h := recordheader.Read(t, recordPath)
		profiles[h.Scheduler.Profile] = true
		if got := h.Input.Params["inflation"]; got != "1.3" {
			t.Errorf("%s: input.params.inflation = %q, want 1.3", e.Name(), got)
		}

		outputPath := filepath.Join(seriesDir, strings.TrimSuffix(e.Name(), ".jsonl")+".csv")
		cmd := exec.Command(fragrate, "--record="+recordPath, "--output="+outputPath)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("fragrate could not read the record %s: %v (output: %s)", e.Name(), err, out)
		}
	}
	if !profiles["FGD"] || !profiles["Tetris"] {
		t.Errorf("record schedulers = %v, want FGD and Tetris", profiles)
	}

	aggregate := filepath.Join(repoRoot, "aggregate", "aggregate.py")
	cmd := exec.Command("uv", "run", aggregate,
		"--records-dir="+recordsDir, "--fragmentation-dir="+seriesDir, "--output-dir="+reportDir,
		"--report-text="+filepath.Join(repoRoot, "experiments", "fgd-tetris-inflation", "report.json"))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("aggregate.py could not aggregate the two records and their series: %v (output: %s)", err, out)
	}
	report, err := os.ReadFile(filepath.Join(reportDir, "report.md"))
	if err != nil {
		t.Fatalf("failed to read the report aggregate.py wrote: %v", err)
	}
	for _, column := range []string{"FGD #0", "Tetris #0"} {
		if !strings.Contains(string(report), column) {
			t.Errorf("the report has no column %q:\n%s", column, report)
		}
	}
	for _, row := range []string{
		"投入量 100% の時点の割り当てられないGPUの割合",
		"投入量 100% の時点の使われたノードの数",
		"投入量 100% の時点の待っているタスクの数",
		"投入量 100% の時点の断片化率",
		"投入量 100% の時点までに完了したタスクの数",
		"JCTの平均(秒)",
		"JCTの中央値(秒)",
		"makespan(秒)",
		"待機時間(秒)",
	} {
		if !strings.Contains(string(report), "| "+row+" |") {
			t.Errorf("the report has no row %q:\n%s", row, report)
		}
	}
	for _, id := range []string{"P1", "P2", "P3"} {
		line, found := "", false
		for _, l := range strings.Split(string(report), "\n") {
			if strings.HasPrefix(l, "- "+id+":") {
				line, found = l, true
			}
		}
		if !found {
			t.Errorf("the report has no prediction %s:\n%s", id, report)
		} else if strings.Contains(line, "n/a") {
			t.Errorf("the prediction %s is not available: %s", id, line)
		}
	}
	if !strings.Contains(string(report), "| 投入量 100% の時点までに完了したタスクの数 | 今回の確かめ | 0.0000 | 0.0000 |") {
		t.Errorf("the report does not show 0 tasks completed at the point for both schedulers:\n%s", report)
	}
	for _, row := range []string{"割り当てられないGPUの割合", "使われたノードの数", "断片化率", "置けない空き資源の量:cpu"} {
		if strings.Contains(string(report), "| "+row) {
			t.Errorf("the report has the row %q of the submission period, which the report text leaves out:\n%s", row, report)
		}
	}
}
