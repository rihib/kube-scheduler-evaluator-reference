//go:build integration

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator-reference/internal/gitrepo"
	"k8s.io/klog/v2"
)

const (
	originalSimulatorCommit = "8f3d6417353c5083c6d56617f255fadd8dc306bc"
	forkSimulatorCommit     = "0ee71433661d6b95ea605ceff40cfafec79b0308"
)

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

func TestRun_FlowsTheFourSchedulersInTheEvaluatorConvertsTheOriginalSimulatorsOutputMatchesTheTwoThatBreakTiesByNameAndAggregatesAllEightRecords(t *testing.T) {
	repoRoot := absolute(t, filepath.Join("..", ".."))
	input := absolute(t, filepath.Join("testdata", "openb_pod_list_small"))
	original := absolute(t, filepath.Join("testdata", "original", "fgd"))
	schedulers := []struct{ name, profile, original string }{
		{"fgd", "FGD", original},
		{"alibaba-name-order", "NameOrder", absolute(t, filepath.Join("testdata", "original", "name-order"))},
	}
	nodesPath := filepath.Join(input, "openb_node_list_gpu_node.yaml")
	podsPath := filepath.Join(input, "openb_pod_list_small.yaml")
	randomSchedulers := []struct{ name, original string }{
		{"fgd-random-tie-break", absolute(t, filepath.Join("testdata", "original", "fgd-random-tie-break"))},
		{"alibaba-random", absolute(t, filepath.Join("testdata", "original", "random"))},
	}
	gitrepo.Init(t)
	evaluatorDir := t.TempDir()
	originalDir := t.TempDir()
	evaluatorRandomDir := t.TempDir()
	originalRandomDir := t.TempDir()

	var stdout, stderr bytes.Buffer
	if code := run([]string{"run", "--nodes=" + nodesPath, "--pods=" + podsPath, "--out=" + evaluatorDir}, &stdout, &stderr, nil, nil, nil, nil); code != 0 {
		t.Fatalf("run: exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	if code := run([]string{"run", "--nodes=" + nodesPath, "--pods=" + podsPath, "--schedulers=fgd-random-tie-break,alibaba-random", "--out=" + evaluatorRandomDir}, &stdout, &stderr, nil, nil, nil, nil); code != 0 {
		t.Fatalf("run the two schedulers that break ties at random: exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	convert := func(name, originalOutput, commit, outDir string) {
		t.Helper()
		if code := run([]string{
			"convert", "--nodes=" + nodesPath, "--pods=" + podsPath,
			"--log=" + filepath.Join(originalOutput, "log.txt"), "--snapshot=" + filepath.Join(originalOutput, "pod-snapshot.yaml"),
			"--scheduler=" + name, "--original-commit=" + commit, "--out=" + outDir,
		}, &stdout, &stderr, nil, nil, nil, nil); code != 0 {
			t.Fatalf("convert %s: exit code = %d, want 0 (stderr: %s)", name, code, stderr.String())
		}
	}
	for _, sch := range schedulers {
		convert(sch.name, sch.original, originalSimulatorCommit, originalDir)
	}
	for _, sch := range randomSchedulers {
		convert(sch.name, sch.original, forkSimulatorCommit, originalRandomDir)
	}
	if got := len(recordFiles(t, evaluatorDir)); got != len(schedulers) {
		t.Fatalf("the evaluator's records = %d, want %d (one per scheduler)", got, len(schedulers))
	}
	if got := len(recordFiles(t, originalDir)); got != len(schedulers) {
		t.Fatalf("the original simulator's records = %d, want %d (one per scheduler)", got, len(schedulers))
	}

	stdout.Reset()
	code := run([]string{"compare", "--evaluator-dir=" + evaluatorDir, "--original-dir=" + originalDir}, &stdout, &stderr, nil, nil, nil, nil)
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
	var allRecords []string
	for _, dir := range []string{evaluatorDir, originalDir, evaluatorRandomDir, originalRandomDir} {
		allRecords = append(allRecords, recordFiles(t, dir)...)
	}
	if len(allRecords) != 8 {
		t.Fatalf("records to aggregate = %d, want 8 (two environments, four schedulers)", len(allRecords))
	}
	for _, recordPath := range allRecords {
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
		t.Fatalf("aggregate.py could not aggregate the eight records: %v (output: %s)", err, out)
	}
	report, err := os.ReadFile(filepath.Join(reportDir, "report.md"))
	if err != nil {
		t.Fatalf("failed to read the report aggregate.py wrote: %v", err)
	}
	for _, environment := range []string{"evaluator", "original-simulator"} {
		for _, profile := range []string{"FGD", "FGDRandomTieBreak", "NameOrder", "Random"} {
			if column := environment + " " + profile + " #0"; !strings.Contains(string(report), column) {
				t.Errorf("the report has no column %q:\n%s", column, report)
			}
		}
		if heading := "### " + environment + ": FGD − NameOrder"; !strings.Contains(string(report), heading) {
			t.Errorf("the report has no section %q:\n%s", heading, report)
		}
		for i, versus := range []string{"FGD", "Random"} {
			line := fmt.Sprintf("- R%d（%s）: 割り当てられないGPUの割合の、同点を乱数で割るFGD − %s — 差 ", i+1, environment, versus)
			if !strings.Contains(string(report), line) {
				t.Errorf("the report has no line %q (the difference of the random-tie FGD against %s the experimenter reads):\n%s", line, versus, report)
			}
		}
	}
	_, tieBreak, found := strings.Cut(string(report), "## 同点を乱数で割ったときの悪化")
	if !found {
		t.Fatalf("the report has no section on how much worse the schedulers get when they split ties at random:\n%s", report)
	}
	tieBreak, _, _ = strings.Cut(tieBreak, "\n## ")
	for _, environment := range []string{"evaluator", "original-simulator"} {
		if heading := "### " + environment; !strings.Contains(tieBreak, heading) {
			t.Errorf("the section has no table for %q:\n%s", environment, tieBreak)
		}
	}
	for _, scheduler := range []string{"FGD", "BestFit", "DotProd", "GpuPacking", "GpuClustering"} {
		if row := "| " + scheduler + " |"; !strings.Contains(tieBreak, row) {
			t.Errorf("the section has no row starting %q:\n%s", row, tieBreak)
		}
	}
	const unallocatableRow = "| 投入量 100% の時点の割り当てられないGPUの割合 | FGDの論文 | 0.0369 |"
	if !strings.Contains(string(report), unallocatableRow) {
		t.Errorf("the report has no row starting %q (0.0369 is 1 - 0.9631, the allocation the simulator's merge rule reads from testdata/original/fgd/analysis_allo.csv, the first column of FGD):\n%s", unallocatableRow, report)
	}
}

func TestRun_BestFitInTheEvaluatorMatchesTheOriginalSimulatorsOutputOnTheSmallInput(t *testing.T) {
	requireTheEvaluatorToMatchTheOriginalSimulatorOnTheSmallInput(t, "bestfit", "BestFit")
}

func TestRun_DotProdInTheEvaluatorMatchesTheOriginalSimulatorsOutputOnTheSmallInput(t *testing.T) {
	requireTheEvaluatorToMatchTheOriginalSimulatorOnTheSmallInput(t, "dotprod", "DotProd")
}

func TestRun_GpuPackingInTheEvaluatorMatchesTheOriginalSimulatorsOutputOnTheSmallInput(t *testing.T) {
	requireTheEvaluatorToMatchTheOriginalSimulatorOnTheSmallInput(t, "gpupacking", "GpuPacking")
}

func TestRun_GpuClusteringInTheEvaluatorMatchesTheOriginalSimulatorsOutputOnTheSmallInput(t *testing.T) {
	requireTheEvaluatorToMatchTheOriginalSimulatorOnTheSmallInput(t, "gpuclustering", "GpuClustering")
}

func requireTheEvaluatorToMatchTheOriginalSimulatorOnTheSmallInput(t *testing.T, scheduler, profile string) {
	t.Helper()
	input := absolute(t, filepath.Join("testdata", "openb_pod_list_small"))
	nodesPath := filepath.Join(input, "openb_node_list_gpu_node.yaml")
	podsPath := filepath.Join(input, "openb_pod_list_small.yaml")
	originalOutput := absolute(t, filepath.Join("testdata", "original", scheduler))
	gitrepo.Init(t)
	evaluatorDir := t.TempDir()
	originalDir := t.TempDir()

	var stdout, stderr bytes.Buffer
	if code := run([]string{"run", "--nodes=" + nodesPath, "--pods=" + podsPath, "--schedulers=" + scheduler, "--out=" + evaluatorDir}, &stdout, &stderr, nil, nil, nil, nil); code != 0 {
		t.Fatalf("run: exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	if code := run([]string{
		"convert", "--nodes=" + nodesPath, "--pods=" + podsPath,
		"--log=" + filepath.Join(originalOutput, "log.txt"), "--snapshot=" + filepath.Join(originalOutput, "pod-snapshot.yaml"),
		"--scheduler=" + scheduler, "--original-commit=" + originalSimulatorCommit, "--out=" + originalDir,
	}, &stdout, &stderr, nil, nil, nil, nil); code != 0 {
		t.Fatalf("convert: exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}

	stdout.Reset()
	code := run([]string{"compare", "--evaluator-dir=" + evaluatorDir, "--original-dir=" + originalDir}, &stdout, &stderr, nil, nil, nil, nil)
	if code != 0 {
		t.Errorf("compare: exit code = %d, want 0 (the records match) (stdout: %s)", code, stdout.String())
	}
	summary := regexp.MustCompile(profile + `: compared (\d+) records, (\d+) matched`).FindStringSubmatch(stdout.String())
	if summary == nil {
		t.Fatalf("compare printed no summary of %s: %s", profile, stdout.String())
	}
	compared, _ := strconv.Atoi(summary[1])
	matched, _ := strconv.Atoi(summary[2])
	if compared == 0 || matched != compared {
		t.Errorf("%s: compared %d, matched %d, want all of a non-zero number matched (stdout: %s)", profile, compared, matched, stdout.String())
	}
}

func runBestFitLoggingTheScoresAndCountTies(t *testing.T, outDir string) string {
	t.Helper()
	repoRoot := absolute(t, filepath.Join("..", ".."))
	input := absolute(t, filepath.Join("testdata", "openb_pod_list_small"))
	gitrepo.Init(t)
	logPath := filepath.Join(t.TempDir(), "kube-scheduler.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatalf("failed to create %s: %v", logPath, err)
	}
	klog.LogToStderr(false)
	klog.SetOutput(logFile)
	t.Cleanup(func() {
		klog.Flush()
		klog.SetOutput(os.Stderr)
		klog.LogToStderr(true)
		logFile.Close()
	})

	var stdout, stderr bytes.Buffer
	if code := run([]string{
		"run", "--nodes=" + filepath.Join(input, "openb_node_list_gpu_node.yaml"), "--pods=" + filepath.Join(input, "openb_pod_list_small.yaml"),
		"--schedulers=bestfit", "--scheduler-log-verbosity=10", "--out=" + outDir,
	}, &stdout, &stderr, nil, nil, nil, nil); code != 0 {
		t.Fatalf("run: exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	klog.Flush()

	tierate := filepath.Join(t.TempDir(), "tierate")
	build := exec.Command("go", "build", "-o", tierate, "./cmd/tierate")
	build.Dir = repoRoot
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("failed to build tierate: %v (output: %s)", err, out)
	}
	outputPath := filepath.Join(t.TempDir(), "ties.csv")
	if out, err := exec.Command(tierate, "--log="+logPath, "--scorer=BestFitScore", "--output="+outputPath).CombinedOutput(); err != nil {
		t.Fatalf("tierate could not read the kube-scheduler's log: %v (output: %s)", err, out)
	}
	return outputPath
}

func TestRun_TheKubeSchedulersLogOfBestFitShowsPlacementsWhereTheHighestScoreWasShared(t *testing.T) {
	outputPath := runBestFitLoggingTheScoresAndCountTies(t, t.TempDir())
	content, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("tierate wrote no counts: %v", err)
	}
	lines := strings.Split(strings.TrimRight(string(content), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("counts = %q, want a header and one row", content)
	}
	row := map[string]string{}
	header := strings.Split(lines[0], ",")
	values := strings.Split(lines[1], ",")
	for i, name := range header {
		row[name] = values[i]
	}
	placements, err := strconv.Atoi(row["placements"])
	if err != nil {
		t.Fatalf("placements = %q is not an integer: %v", row["placements"], err)
	}
	tied, err := strconv.Atoi(row["tied_placements"])
	if err != nil {
		t.Fatalf("tied_placements = %q is not an integer: %v", row["tied_placements"], err)
	}
	if placements == 0 || tied == 0 {
		t.Errorf("placements = %d, tied placements = %d, want both above 0 (BestFit's own score is shared by several nodes on this input) (counts: %s)", placements, tied, content)
	}
}

func TestRun_TheTieRatesTierateWritesFillTheTieRateColumnOfTheReport(t *testing.T) {
	repoRoot := absolute(t, filepath.Join("..", ".."))
	input := absolute(t, filepath.Join("testdata", "openb_pod_list_small"))
	recordsDir := t.TempDir()
	counts := runBestFitLoggingTheScoresAndCountTies(t, recordsDir)
	var stdout, stderr bytes.Buffer
	if code := run([]string{
		"run", "--nodes=" + filepath.Join(input, "openb_node_list_gpu_node.yaml"), "--pods=" + filepath.Join(input, "openb_pod_list_small.yaml"),
		"--schedulers=bestfit-random-tie-break", "--out=" + recordsDir,
	}, &stdout, &stderr, nil, nil, nil, nil); code != 0 {
		t.Fatalf("run the scheduler that breaks ties at random: exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	tieRates := t.TempDir()
	if err := os.MkdirAll(filepath.Join(tieRates, "evaluator"), 0o755); err != nil {
		t.Fatalf("failed to create the tie rate folder: %v", err)
	}
	content, err := os.ReadFile(counts)
	if err != nil {
		t.Fatalf("tierate wrote no counts: %v", err)
	}
	if err := os.WriteFile(filepath.Join(tieRates, "evaluator", "BestFit.csv"), content, 0o644); err != nil {
		t.Fatalf("failed to place the counts as the tie rates of BestFit: %v", err)
	}

	reportDir := t.TempDir()
	aggregate := exec.Command("uv", "run", filepath.Join(repoRoot, "aggregate", "aggregate.py"),
		"--records-dir="+recordsDir, "--tie-rate-dir="+tieRates, "--output-dir="+reportDir,
		"--report-text="+filepath.Join(repoRoot, "experiments", "fgd-sim-crosscheck", "report.json"))
	if out, err := aggregate.CombinedOutput(); err != nil {
		t.Fatalf("aggregate.py could not aggregate the records with the tie rates tierate wrote: %v (output: %s)", err, out)
	}
	report, err := os.ReadFile(filepath.Join(reportDir, "report.md"))
	if err != nil {
		t.Fatalf("failed to read the report aggregate.py wrote: %v", err)
	}
	row := regexp.MustCompile(`\| BestFit \|[^|\n]*\|[^|\n]*\|[^|\n]*\| 0\.\d+ \|`)
	if !row.Match(report) {
		t.Errorf("the report has no BestFit row with a tie rate:\n%s", report)
	}
}

const standInSimulator = `#!/bin/sh
# Stands in for the original simulator: copies what the real one wrote for the small input, chosen by the policy flags.
testdata=%q
out=""
policy=""
random_ties=""
while [ $# -gt 0 ]; do
  case "$1" in
    -d) out="$2"; shift 2 ;;
    -FGD) policy=fgd; shift 2 ;;
    -BestFit) policy=bestfit; shift 2 ;;
    -DotProd) policy=dotprod; shift 2 ;;
    -GpuPacking) policy=gpupacking; shift 2 ;;
    -GpuClustering) policy=gpuclustering; shift 2 ;;
    -Random) policy=random; shift 2 ;;
    --tie-break) random_ties=-random-tie-break; shift 2 ;;
    -gpusel) if [ "$2" = best ] && [ -z "$policy" ]; then policy=name-order; fi; shift 2 ;;
    *) shift ;;
  esac
done
if [ "$policy" = random ]; then random_ties=""; fi
source="$testdata/original/$policy$random_ties"
mkdir -p "$out/snapshot/yaml/InitSchedule"
cp "$source/log.txt" "$out/log-stand-in.log"
cp "$source/pod-snapshot.yaml" "$out/snapshot/yaml/InitSchedule/pod-snapshot.yaml"
`

func TestRun_SeedFlowsTwentyFourRunsInBothEnvironmentsAndWritesTheSeedsReportAndResult(t *testing.T) {
	repoRoot := absolute(t, filepath.Join("..", ".."))
	testdata := absolute(t, "testdata")
	input := filepath.Join(testdata, "openb_pod_list_small")
	binDir := t.TempDir()
	for _, command := range []struct{ name, pkg string }{
		{"xc", "./experiments/fgd-sim-crosscheck"}, {"fragrate", "./cmd/fragrate"}, {"namerank", "./cmd/namerank"}, {"tierate", "./cmd/tierate"},
	} {
		build := exec.Command("go", "build", "-o", filepath.Join(binDir, command.name), command.pkg)
		build.Dir = repoRoot
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("failed to build %s: %v (output: %s)", command.name, err, out)
		}
	}
	simulators := t.TempDir()
	original := filepath.Join(simulators, "original-simulator")
	fork := filepath.Join(simulators, "fork-simulator")
	for _, path := range []string{original, fork} {
		if err := os.WriteFile(path, []byte(fmt.Sprintf(standInSimulator, testdata)), 0o755); err != nil {
			t.Fatalf("failed to write the stand-in simulator %s: %v", path, err)
		}
	}
	gitrepo.Init(t)
	outDir := filepath.Join(t.TempDir(), "seed-42")

	var stdout, stderr bytes.Buffer
	code := run([]string{
		"seed", "--nodes=" + filepath.Join(input, "openb_node_list_gpu_node.yaml"), "--pods=" + filepath.Join(input, "openb_pod_list_small.yaml"),
		"--seed=42", "--out-dir=" + outDir, "--original-simulator=" + original, "--fork-simulator=" + fork, "--fork-commit=" + forkSimulatorCommit,
		"--bin-dir=" + binDir, "--aggregate=" + filepath.Join(repoRoot, "aggregate", "aggregate.py"),
		"--report-text=" + filepath.Join(repoRoot, "experiments", "fgd-sim-crosscheck", "report.json"),
	}, &stdout, &stderr, nil, nil, nil, nil)
	if code != 0 {
		t.Fatalf("seed: exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}

	if got := len(recordFiles(t, filepath.Join(outDir, "all-records"))); got != 24 {
		t.Errorf("records aggregated = %d, want 24", got)
	}
	for _, profile := range []string{"BestFit", "DotProd", "FGD", "GpuClustering", "GpuPacking", "NameOrder"} {
		summary := regexp.MustCompile(profile + `: compared (\d+) records, (\d+) matched`).FindStringSubmatch(stdout.String())
		if summary == nil {
			t.Errorf("the output has no summary of %s: %s", profile, stdout.String())
			continue
		}
		if summary[1] == "0" || summary[1] != summary[2] {
			t.Errorf("%s: compared %s, matched %s, want all of a non-zero number matched", profile, summary[1], summary[2])
		}
	}
	report, err := os.ReadFile(filepath.Join(outDir, "report", "report.md"))
	if err != nil {
		t.Fatalf("no report: %v", err)
	}
	for _, want := range []string{"## 流した計算機", "## 同点を乱数で割ったときの悪化", "## 名前の順の順位", "## 記録の一致", "| FGD | "} {
		if !strings.Contains(string(report), want) {
			t.Errorf("the report lacks %q:\n%s", want, report)
		}
	}
	var result struct {
		Seed         string `json:"seed"`
		Environments map[string]map[string]struct {
			TieRate *float64 `json:"tie_rate"`
			Rank    *struct {
				Mean *float64 `json:"mean"`
			} `json:"rank"`
		} `json:"environments"`
		RecordMatch map[string]struct {
			Compared int `json:"compared"`
			Matched  int `json:"matched"`
		} `json:"record_match"`
	}
	content, err := os.ReadFile(filepath.Join(outDir, "report", "seed-result.json"))
	if err != nil {
		t.Fatalf("no seed-result.json: %v", err)
	}
	if err := json.Unmarshal(content, &result); err != nil {
		t.Fatalf("seed-result.json: %v\n%s", err, content)
	}
	if result.Seed != "42" {
		t.Errorf("seed-result.json seed = %q, want 42", result.Seed)
	}
	if rate := result.Environments["evaluator"]["FGD"].TieRate; rate == nil || *rate <= 0 {
		t.Errorf("the tie rate of FGD in the evaluator = %v, want a number above 0 (counted from the scores in the kube-scheduler's log)", rate)
	}
	if rank := result.Environments["evaluator"]["FGD"].Rank; rank == nil || rank.Mean == nil {
		t.Errorf("the name-order rank of FGD in the evaluator = %v, want a mean", rank)
	}
	if result.Environments["original-simulator"]["FGD"].TieRate != nil {
		t.Errorf("the original simulator has a tie rate, want none (its scores are not in a kube-scheduler log)")
	}
	if m := result.RecordMatch["FGD"]; m.Compared == 0 || m.Matched != m.Compared {
		t.Errorf("record_match of FGD = %+v, want all of a non-zero number matched", m)
	}
	for _, name := range []string{"fgd", "bestfit", "dotprod", "gpupacking", "gpuclustering"} {
		if _, err := os.Stat(filepath.Join(outDir, "log", "evaluator-"+name+".stderr.gz")); err != nil {
			t.Errorf("the compressed kube-scheduler log of %s is missing: %v", name, err)
		}
	}
	laySeedsSideBySide(t, repoRoot, filepath.Join(outDir, "report", "seed-result.json"))
}

func laySeedsSideBySide(t *testing.T, repoRoot, seed42 string) {
	t.Helper()
	content, err := os.ReadFile(seed42)
	if err != nil {
		t.Fatalf("failed to read %s: %v", seed42, err)
	}
	copyOfSeed42 := bytes.Replace(content, []byte(`"seed": "42"`), []byte(`"seed": "43"`), 1)
	if bytes.Equal(copyOfSeed42, content) {
		t.Fatalf("no seed to rewrite in %s:\n%s", seed42, content)
	}
	dir := t.TempDir()
	seed43 := filepath.Join(dir, "seed-43-result.json")
	if err := os.WriteFile(seed43, copyOfSeed42, 0o644); err != nil {
		t.Fatalf("failed to write %s: %v", seed43, err)
	}
	summaryDir := filepath.Join(dir, "summary")
	cmd := exec.Command("uv", "run", filepath.Join(repoRoot, "aggregate", "aggregate.py"), "seed-summary",
		"--seed-result", seed42, "--seed-result", seed43, "--expected-seeds", "42,43", "--output-dir", summaryDir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("aggregate.py seed-summary failed: %v (output: %s)", err, out)
	}
	summary, err := os.ReadFile(filepath.Join(summaryDir, "seed-summary.md"))
	if err != nil {
		t.Fatalf("no seed-summary.md: %v", err)
	}
	if !regexp.MustCompile(`\| スケジューラ \| 42 \| 43 \| 平均 \| 最小 \| 最大 \|`).Match(summary) {
		t.Errorf("the summary has no table of seeds 42 and 43 side by side:\n%s", summary)
	}
	if strings.Contains(string(summary), "欠けたシード") {
		t.Errorf("the summary names a missing seed although both were given:\n%s", summary)
	}
}
