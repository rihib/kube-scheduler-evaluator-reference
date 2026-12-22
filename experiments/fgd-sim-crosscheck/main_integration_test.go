//go:build integration

package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator-reference/internal/gitrepo"
)

const originalSimulatorCommit = "8f3d6417353c5083c6d56617f255fadd8dc306bc"

func absolute(t *testing.T, path string) string {
	t.Helper()
	abs, err := filepath.Abs(path)
	if err != nil {
		t.Fatalf("failed to make %s absolute: %v", path, err)
	}
	return abs
}

func recordFiles(t *testing.T, dir string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.jsonl"))
	if err != nil {
		t.Fatalf("failed to list the records in %s: %v", dir, err)
	}
	return files
}

func TestRun_FlowsFGDAndNameOrderInTheEvaluatorConvertsTheOriginalSimulatorsOutputAndMatchesThemAllThroughToAggregation(t *testing.T) {
	repoRoot := absolute(t, filepath.Join("..", ".."))
	input := absolute(t, filepath.Join("testdata", "openb_pod_list_small"))
	original := absolute(t, filepath.Join("testdata", "original", "fgd"))
	schedulers := []struct{ name, profile, original string }{
		{"fgd", "FGD", original},
		{"alibaba-name-order", "NameOrder", absolute(t, filepath.Join("testdata", "original", "name-order"))},
	}
	nodesPath := filepath.Join(input, "openb_node_list_gpu_node.yaml")
	podsPath := filepath.Join(input, "openb_pod_list_small.yaml")
	gitrepo.Init(t)
	evaluatorDir := t.TempDir()
	originalDir := t.TempDir()

	var stdout, stderr bytes.Buffer
	if code := run([]string{"run", "--nodes=" + nodesPath, "--pods=" + podsPath, "--out=" + evaluatorDir}, &stdout, &stderr, nil, nil); code != 0 {
		t.Fatalf("run: exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	for _, sch := range schedulers {
		if code := run([]string{
			"convert", "--nodes=" + nodesPath, "--pods=" + podsPath,
			"--log=" + filepath.Join(sch.original, "log.txt"), "--snapshot=" + filepath.Join(sch.original, "pod-snapshot.yaml"),
			"--scheduler=" + sch.name, "--original-commit=" + originalSimulatorCommit, "--out=" + originalDir,
		}, &stdout, &stderr, nil, nil); code != 0 {
			t.Fatalf("convert %s: exit code = %d, want 0 (stderr: %s)", sch.name, code, stderr.String())
		}
	}
	if got := len(recordFiles(t, evaluatorDir)); got != len(schedulers) {
		t.Fatalf("the evaluator's records = %d, want %d (one per scheduler)", got, len(schedulers))
	}
	if got := len(recordFiles(t, originalDir)); got != len(schedulers) {
		t.Fatalf("the original simulator's records = %d, want %d (one per scheduler)", got, len(schedulers))
	}

	stdout.Reset()
	code := run([]string{"compare", "--evaluator-dir=" + evaluatorDir, "--original-dir=" + originalDir}, &stdout, &stderr, nil, nil)
	if code != 0 {
		t.Errorf("compare: exit code = %d, want 0 (the records match) (stdout: %s)", code, stdout.String())
	}
	for _, sch := range schedulers {
		summary := regexp.MustCompile(sch.profile + `: compared (\d+) records, (\d+) matched`).FindStringSubmatch(stdout.String())
		if summary == nil {
			t.Fatalf("compare printed no summary of %s: %s", sch.profile, stdout.String())
		}
		compared, _ := strconv.Atoi(summary[1])
		matched, _ := strconv.Atoi(summary[2])
		if compared == 0 || matched != compared {
			t.Errorf("%s: compared %d, matched %d, want all of a non-zero number matched (stdout: %s)", sch.profile, compared, matched, stdout.String())
		}
	}

	fragrate := filepath.Join(t.TempDir(), "fragrate")
	build := exec.Command("go", "build", "-o", fragrate, "./cmd/fragrate")
	build.Dir = repoRoot
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("failed to build fragrate: %v (output: %s)", err, out)
	}
	for _, dir := range []string{evaluatorDir, originalDir} {
		seriesDir := t.TempDir()
		reportDir := t.TempDir()
		for _, recordPath := range recordFiles(t, dir) {
			outputPath := filepath.Join(seriesDir, strings.TrimSuffix(filepath.Base(recordPath), ".jsonl")+".csv")
			if out, err := exec.Command(fragrate, "--record="+recordPath, "--output="+outputPath).CombinedOutput(); err != nil {
				t.Fatalf("fragrate could not read the record %s: %v (output: %s)", recordPath, err, out)
			}
		}
		aggregateArgs := []string{
			"run", filepath.Join(repoRoot, "aggregate", "aggregate.py"),
			"--records-dir=" + dir, "--fragmentation-dir=" + seriesDir, "--output-dir=" + reportDir,
			"--report-text=" + filepath.Join(repoRoot, "experiments", "fgd-sim-crosscheck", "report.json"),
		}
		if dir == originalDir {
			aggregateArgs = append(aggregateArgs, "--allocation-table="+filepath.Join(original, "analysis_allo.csv"))
		}
		aggregate := exec.Command("uv", aggregateArgs...)
		if out, err := aggregate.CombinedOutput(); err != nil {
			t.Fatalf("aggregate.py could not aggregate the records in %s: %v (output: %s)", dir, err, out)
		}
		report, err := os.ReadFile(filepath.Join(reportDir, "report.md"))
		if err != nil {
			t.Fatalf("failed to read the report aggregate.py wrote for %s: %v", dir, err)
		}
		if !strings.Contains(string(report), "FGD #0") {
			t.Errorf("the report of %s has no column %q:\n%s", dir, "FGD #0", report)
		}
		if !strings.Contains(string(report), "投入量 100% の時点の割り当てられないGPUの割合") {
			t.Errorf("the report of %s has no row of the unallocatable GPU fraction at 100%% arrival:\n%s", dir, report)
		}
		hasAllocation := strings.Contains(string(report), "- 投入量 100% の点の割り当て率の平均: 96.31%")
		if (dir == originalDir) != hasAllocation {
			t.Errorf("the report of %s: allocation line present = %v, want %v (96.31 is what the simulator's merge rule reads from testdata/original/fgd/analysis_allo.csv):\n%s", dir, hasAllocation, dir == originalDir, report)
		}
	}
}
