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
	recordsDir := t.TempDir()
	seriesDir := t.TempDir()
	reportDir := t.TempDir()
	for _, recordPath := range append(recordFiles(t, evaluatorDir), recordFiles(t, originalDir)...) {
		content, err := os.ReadFile(recordPath)
		if err != nil {
			t.Fatalf("failed to read the record %s: %v", recordPath, err)
		}
		if err := os.WriteFile(filepath.Join(recordsDir, filepath.Base(recordPath)), content, 0o644); err != nil {
			t.Fatalf("failed to copy the record %s: %v", recordPath, err)
		}
		outputPath := filepath.Join(seriesDir, strings.TrimSuffix(filepath.Base(recordPath), ".jsonl")+".csv")
		if out, err := exec.Command(fragrate, "--record="+recordPath, "--output="+outputPath).CombinedOutput(); err != nil {
			t.Fatalf("fragrate could not read the record %s: %v (output: %s)", recordPath, err, out)
		}
	}
	aggregate := exec.Command("uv", "run", filepath.Join(repoRoot, "aggregate", "aggregate.py"),
		"--records-dir="+recordsDir, "--fragmentation-dir="+seriesDir, "--output-dir="+reportDir,
		"--report-text="+filepath.Join(repoRoot, "experiments", "fgd-sim-crosscheck", "report.json"))
	if out, err := aggregate.CombinedOutput(); err != nil {
		t.Fatalf("aggregate.py could not aggregate the four records: %v (output: %s)", err, out)
	}
	report, err := os.ReadFile(filepath.Join(reportDir, "report.md"))
	if err != nil {
		t.Fatalf("failed to read the report aggregate.py wrote: %v", err)
	}
	for _, column := range []string{"evaluator FGD #0", "evaluator NameOrder #0", "original-simulator FGD #0", "original-simulator NameOrder #0"} {
		if !strings.Contains(string(report), column) {
			t.Errorf("the report has no column %q:\n%s", column, report)
		}
	}
	for _, heading := range []string{"### evaluator: FGD − NameOrder", "### original-simulator: FGD − NameOrder"} {
		if !strings.Contains(string(report), heading) {
			t.Errorf("the report has no section %q:\n%s", heading, report)
		}
	}
	const unallocatableRow = "| 投入量 100% の時点の割り当てられないGPUの割合 | FGDの論文 | 0.0369 | 0.0369 | 0.0369 | 0.0369 |"
	if !strings.Contains(string(report), unallocatableRow) {
		t.Errorf("the report has no row %q (0.0369 is 1 - 0.9631, the allocation the simulator's merge rule reads from testdata/original/fgd/analysis_allo.csv):\n%s", unallocatableRow, report)
	}
}
