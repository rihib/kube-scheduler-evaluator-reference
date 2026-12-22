//go:build integration

package main

import (
	"bytes"
	"github.com/pfnet/kube-scheduler-evaluator-reference/internal/gitrepo"
	"github.com/pfnet/kube-scheduler-evaluator-reference/internal/recordheader"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

var repoRoot = func() string {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		panic(err)
	}
	return root
}()

func TestRun_WritesOneRecordFilePerSchedulerToRealOutputDir(t *testing.T) {
	gitrepo.Init(t)
	nodesPath := writeTempCSV(t, "nodes.csv", runTestNodesCSV)
	podsPath := writeTempCSV(t, runTestPodsFile, runTestPodsCSV)
	outDir := t.TempDir()

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
		"--seed=1",
		"--shrink=1.0",
		"--rho=0.03",
		"--iterations=1",
		"--out=" + outDir,
	}, &stderr, nil, nil)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}

	entries, err := os.ReadDir(outDir)
	if err != nil {
		t.Fatalf("failed to read output dir: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("record file count = %d, want 2 (one per scheduler): %v", len(entries), entries)
	}

	profiles := map[string]bool{}
	for _, e := range entries {
		h := recordheader.Read(t, filepath.Join(outDir, e.Name()))
		if got := h.Input.Params["rho"]; got != "0.03" {
			t.Errorf("input.params.rho = %q, want 0.03", got)
		}
		profiles[h.Scheduler.Profile] = true
	}
	if !profiles[fgdSchedulerProfile] {
		t.Errorf("no record file has scheduler.profile = %q: %v", fgdSchedulerProfile, profiles)
	}
	if !profiles[tetrisSchedulerProfile] {
		t.Errorf("no record file has scheduler.profile = %q: %v", tetrisSchedulerProfile, profiles)
	}
}

func TestRun_WritesRecordAggregateCanTurnIntoReport(t *testing.T) {
	gitrepo.Init(t)
	nodesPath := writeTempCSV(t, "nodes.csv", runTestNodesCSV)
	podsPath := writeTempCSV(t, runTestPodsFile, runTestPodsCSV)
	recordsDir := t.TempDir()
	reportDir := t.TempDir()

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
		"--seed=1",
		"--shrink=1.0",
		"--rho=0.03",
		"--iterations=1",
		"--out=" + recordsDir,
	}, &stderr, nil, nil)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}

	aggregate := filepath.Join(repoRoot, "aggregate", "aggregate.py")
	cmd := exec.Command("uv", "run", aggregate,
		"--records-dir="+recordsDir, "--output-dir="+reportDir,
		"--report-text="+filepath.Join(repoRoot, "experiments", "fgd-tetris", "report.json"))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("aggregate.py could not read the record this command wrote: %v (output: %s)", err, out)
	}

	report, err := os.ReadFile(filepath.Join(reportDir, "report.md"))
	if err != nil {
		t.Fatalf("failed to read the report aggregate.py wrote: %v", err)
	}
	if !strings.HasPrefix(string(report), "# FGDとTetrisを比べる報告") {
		t.Errorf("the report does not start with the title of the experiment's report text:\n%s", report)
	}
	if !strings.Contains(string(report), "## 比べる向きと予測") {
		t.Errorf("report has no comparisons section:\n%s", report)
	}
}

func TestRun_FourRecordsAreMeasuredFromTheRecordsAloneAndAggregated(t *testing.T) {
	gitrepo.Init(t)
	nodesPath := writeTempCSV(t, "nodes.csv", runTestNodesCSV)
	podsPath := writeTempCSV(t, runTestPodsFile, runTestPodsCSV)
	recordsDir := t.TempDir()
	seriesDir := t.TempDir()
	reportDir := t.TempDir()

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
		"--seed=1",
		"--shrink=1.0",
		"--rho=0.03",
		"--iterations=2",
		"--out=" + recordsDir,
	}, &stderr, nil, nil)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	entries, err := os.ReadDir(recordsDir)
	if err != nil {
		t.Fatalf("failed to read output dir: %v", err)
	}
	if len(entries) != 4 {
		t.Fatalf("record file count = %d, want 4 (two schedulers, two iterations): %v", len(entries), entries)
	}

	fragrate := filepath.Join(t.TempDir(), "fragrate")
	build := exec.Command("go", "build", "-o", fragrate, "./cmd/fragrate")
	build.Dir = repoRoot
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("failed to build fragrate: %v (output: %s)", err, out)
	}
	for _, e := range entries {
		stem := strings.TrimSuffix(e.Name(), ".jsonl")
		outputPath := filepath.Join(seriesDir, stem+".csv")
		cmd := exec.Command(fragrate, "--record="+filepath.Join(recordsDir, e.Name()), "--output="+outputPath)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("fragrate could not read the record %s from the record alone: %v (output: %s)", e.Name(), err, out)
		}
		series, err := os.ReadFile(outputPath)
		if err != nil {
			t.Fatalf("failed to read the series fragrate wrote: %v", err)
		}
		if lines := strings.Split(strings.TrimRight(string(series), "\n"), "\n"); len(lines) < 2 {
			t.Errorf("series of %s has %d line(s), want a header and at least one time point:\n%s", e.Name(), len(lines), series)
		}
	}

	aggregate := filepath.Join(repoRoot, "aggregate", "aggregate.py")
	cmd := exec.Command("uv", "run", aggregate,
		"--records-dir="+recordsDir, "--fragmentation-dir="+seriesDir, "--output-dir="+reportDir,
		"--report-text="+filepath.Join(repoRoot, "experiments", "fgd-tetris", "report.json"))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("aggregate.py could not aggregate the four records and their series: %v (output: %s)", err, out)
	}
	report, err := os.ReadFile(filepath.Join(reportDir, "report.md"))
	if err != nil {
		t.Fatalf("failed to read the report aggregate.py wrote: %v", err)
	}
	for _, column := range []string{"FGD #0", "FGD #1", "Tetris #0", "Tetris #1"} {
		if !strings.Contains(string(report), column) {
			t.Errorf("the report has no column %q:\n%s", column, report)
		}
	}
	if !strings.Contains(string(report), "### FGD − Tetris") {
		t.Errorf("the report has no difference between the schedulers:\n%s", report)
	}
	for _, line := range strings.Split(string(report), "\n") {
		if strings.HasPrefix(line, "| 断片化率") && strings.Contains(line, "n/a") {
			t.Errorf("the fragmentation rate of some run is n/a although every record has its series: %s", line)
		}
	}
}

func TestRun_CountsTheFreeGPUOfAnotherModelAsFragmentationInTheSeries(t *testing.T) {
	gitrepo.Init(t)
	nodesPath := writeTempCSV(t, "nodes.csv", "sn,cpu_milli,memory_mib,gpu,model\n"+
		"openb-node-0000,32000,262144,1,T4\n"+
		"openb-node-0001,32000,262144,1,V100M16\n")
	podsPath := writeTempCSV(t, runTestPodsFile, "name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time\n"+
		"openb-pod-0000,1000,1024,1,1000,V100M16,LS,Running,0,100,0\n"+
		"openb-pod-0001,1000,1024,1,1000,V100M16,LS,Running,50,150,50\n")
	recordsDir := t.TempDir()

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
		"--seed=1",
		"--shrink=1.0",
		"--rho=0.5",
		"--iterations=1",
		"--schedulers=fgd",
		"--out=" + recordsDir,
	}, &stderr, nil, nil)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	entries, err := os.ReadDir(recordsDir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("record files = %v (err %v), want exactly 1", entries, err)
	}

	fragrate := filepath.Join(t.TempDir(), "fragrate")
	build := exec.Command("go", "build", "-o", fragrate, "./cmd/fragrate")
	build.Dir = repoRoot
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("failed to build fragrate: %v (output: %s)", err, out)
	}
	seriesPath := filepath.Join(t.TempDir(), "series.csv")
	cmd := exec.Command(fragrate, "--record="+filepath.Join(recordsDir, entries[0].Name()), "--output="+seriesPath)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("fragrate could not read the record: %v (output: %s)", err, out)
	}
	series, err := os.ReadFile(seriesPath)
	if err != nil {
		t.Fatalf("failed to read the series fragrate wrote: %v", err)
	}

	lines := strings.Split(strings.TrimRight(string(series), "\n"), "\n")
	column := map[string]int{}
	for i, name := range strings.Split(lines[0], ",") {
		column[name] = i
	}
	waiting := 0
	for _, line := range lines[1:] {
		fields := strings.Split(line, ",")
		if fields[column["pending_gpu_request_milli"]] == "0" {
			continue
		}
		waiting++
		if got := fields[column["fragmentation_amount_milli"]]; got != "1000" {
			t.Errorf("row %q: fragmentation = %s while a Pod waits for the V100 node, want 1000 (the free T4 GPU)", line, got)
		}
	}
	if waiting == 0 {
		t.Errorf("no row of the series has a waiting Pod:\n%s", series)
	}
}

func TestRun_FailsWhenPodsPathDoesNotExist(t *testing.T) {
	gitrepo.Init(t)
	nodesPath := writeTempCSV(t, "nodes.csv", runTestNodesCSV)
	outDir := t.TempDir()

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=/no/such/file.csv",
		"--out=" + outDir,
	}, &stderr, nil, nil)
	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	entries, err := os.ReadDir(outDir)
	if err == nil && len(entries) != 0 {
		t.Errorf("record files = %v, want none", entries)
	}
}

func TestRun_FailsWhenNodesPathDoesNotExist(t *testing.T) {
	gitrepo.Init(t)
	podsPath := writeTempCSV(t, runTestPodsFile, runTestPodsCSV)
	outDir := t.TempDir()

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=/no/such/file.csv",
		"--pods=" + podsPath,
		"--out=" + outDir,
	}, &stderr, nil, nil)
	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	entries, err := os.ReadDir(outDir)
	if err == nil && len(entries) != 0 {
		t.Errorf("record files = %v, want none", entries)
	}
}

func runWithSchedulers(t *testing.T, schedulers string) (names []string, headers []recordheader.Header) {
	t.Helper()
	gitrepo.Init(t)
	outDir := t.TempDir()
	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + filepath.Join(repoRoot, "testdata", "openb", "openb_node_list_all_node.csv"),
		"--pods=" + filepath.Join(repoRoot, "testdata", "openb", "openb_pod_list_default.csv"),
		"--seed=1",
		"--shrink=1.0",
		"--rho=0.03",
		"--iterations=1",
		"--schedulers=" + schedulers,
		"--out=" + outDir,
	}, &stderr, nil, nil)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	entries, err := os.ReadDir(outDir)
	if err != nil {
		t.Fatalf("failed to read output dir: %v", err)
	}
	stamp := func(name string) string {
		base := strings.TrimSuffix(name, ".jsonl")
		return base[strings.LastIndex(base, "-")+1:]
	}
	sort.Slice(entries, func(i, j int) bool { return stamp(entries[i].Name()) < stamp(entries[j].Name()) })
	for _, e := range entries {
		names = append(names, e.Name())
		headers = append(headers, recordheader.Read(t, filepath.Join(outDir, e.Name())))
	}
	return names, headers
}

func TestRun_WritesOnlyTetrisRecordWhenOnlyTetrisIsSelected(t *testing.T) {
	names, headers := runWithSchedulers(t, "tetris")
	if len(names) != 1 {
		t.Fatalf("record file count = %d, want 1: %v", len(names), names)
	}
	if headers[0].Scheduler.Profile != "Tetris" {
		t.Errorf("scheduler.profile = %q, want %q", headers[0].Scheduler.Profile, "Tetris")
	}
	if !strings.Contains(names[0], "tetris") {
		t.Errorf("record file name %q does not name the scheduler", names[0])
	}
}

func TestRun_WritesRecordsInTheOrderOfTheSelectedSchedulers(t *testing.T) {
	names, headers := runWithSchedulers(t, "tetris,fgd")
	if len(names) != 2 {
		t.Fatalf("record file count = %d, want 2: %v", len(names), names)
	}
	if headers[0].Scheduler.Profile != "Tetris" || headers[1].Scheduler.Profile != "FGD" {
		t.Errorf("profiles in creation order = [%q %q], want [Tetris FGD]", headers[0].Scheduler.Profile, headers[1].Scheduler.Profile)
	}
	if !strings.Contains(names[0], "tetris") || !strings.Contains(names[1], "fgd") {
		t.Errorf("record file names %v do not name their schedulers", names)
	}
}
