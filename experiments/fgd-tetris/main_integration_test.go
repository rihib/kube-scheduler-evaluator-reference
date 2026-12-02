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

// runTestNodesCSV, runTestPodsFile, runTestPodsCSV and writeTempCSV are also
// defined, identically, in main_test.go: that file has no build tag, so it
// is compiled together with this one whenever -tags integration is passed,
// and redeclaring them here would be a build error.

// repoRoot is this repository's root, resolved before any test changes directory.
var repoRoot = func() string {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		panic(err)
	}
	return root
}()

// 本物の記録の出力先（一時フォルダ）に向けて動かすと、記録のファイルが2つ
// できる（FGD と Tetris の2本を1つのコマンドで流すと、同じ形の記録が2つ残る）。
// どちらの1行目も input.params.rho が指定した値を
// 持ち、scheduler.profile でどちらのスケジューラで動かしたかが区別できる。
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

// このコマンドが書いた記録を、集計のコマンド（aggregate/aggregate.py）が、この実験の
// ディレクトリの報告の文章（report.json）と一緒に読んで報告にできる。記録を書く側と
// 読む側は別の言語なので、ヘッダの項目の名前（input.*・execution.*・scheduler.profile・
// iteration）が食い違っても、どちらかのテストだけでは落ちない。報告の題と予測の節が
// 実験の文章から出ていることまで確かめる。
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

	// aggregate.py は PEP723 のインラインスクリプトなので、uv が依存を解決
	// して流す。uv が無ければこの境目の検査が静かに消えるので、飛ばさずに
	// 落とす。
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
	if !strings.Contains(string(report), "## 予測") {
		t.Errorf("report has no predictions section:\n%s", report)
	}
}

// FGD と Tetris を反復 2 回ずつ流して書いた 4 つの記録を、計測のコマンド（cmd/fragrate）に
// 記録だけを渡して 4 つの時系列にし、集計のコマンドに記録と時系列と報告の文章を渡すと、
// スケジューラごと・反復の番号ごとの列と、スケジューラの間の差の信頼区間が出る。入力の
// トレースも流したときの引数も、計測と集計には渡さない。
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

	// fragrate は別のコマンド（別の main パッケージ）なので、本番と同じ形で動かす。毎回
	// go run で作り直さないよう、一度だけ作る。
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

// 型を指定した Pod を含む入力で流した記録から断片化の系列を書くと、型の合わない GPU の
// 空きが断片として数えられる。T4 のノードと V100 のノードが GPU を 1 枚ずつ持ち、Pod は
// V100 を指定して GPU を 1 枚求める。Pod は V100 のノードに 1 つずつしか置けないので、後の
// Pod が待っている間は、T4 の空いた GPU 1 枚分（1000 milli）が断片化の量になる。
// V100 のノードを置くのは、置ける先が無い Pod があると、評価が最後まで終わらないため。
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

	waiting := 0
	for _, line := range strings.Split(strings.TrimRight(string(series), "\n"), "\n")[1:] {
		fields := strings.Split(line, ",")
		if fields[3] == "0" {
			continue
		}
		waiting++
		if fields[1] != "1000" {
			t.Errorf("row %q: fragmentation = %s while a Pod waits for the V100 node, want 1000 (the free T4 GPU)", line, fields[1])
		}
	}
	if waiting == 0 {
		t.Errorf("no row of the series has a waiting Pod:\n%s", series)
	}
}

// Pod の CSV のパスが存在しないときは、終了コードが0でなく、記録のファイルは
// 1つもできない。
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

// ノードの CSV のパスが存在しないときも、終了コードが0でなく、記録のファイルは
// 1つもできない。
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

// runWithSchedulers runs the entry on the openb-shaped CSVs checked into the
// repository, passing schedulers to --schedulers, and returns the record file
// names in the order the records were created (each name ends with the
// creation time in nanoseconds, "...-iteration1-<ns>.jsonl") and their headers.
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

// スケジューラに Tetris だけを指定すると、Tetris の記録が 1 つだけできる。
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

// Tetris と FGD の順に指定すると、その順で 2 つの記録ができ、ファイル名でどちらの
// スケジューラの記録かがわかる。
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
