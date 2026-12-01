//go:build integration

package main

import (
	"bytes"
	"encoding/json"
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

// recordHeader is the subset of the transition record's header line
// (units/U01.md) this test needs.
type recordHeader struct {
	Input struct {
		Rho float64 `json:"rho"`
	} `json:"input"`
	Scheduler struct {
		Profile string `json:"profile"`
	} `json:"scheduler"`
}

func readHeader(t *testing.T, path string) recordHeader {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("failed to read record file %s: %v", path, err)
	}
	firstLine := strings.SplitN(string(data), "\n", 2)[0]
	var h recordHeader
	if err := json.Unmarshal([]byte(firstLine), &h); err != nil {
		t.Fatalf("header line of %s is not valid JSON: %v (line: %s)", path, err, firstLine)
	}
	return h
}

// 本物の記録の出力先（一時フォルダ）に向けて動かすと、記録のファイルが2つ
// できる（units/U06.md のシナリオ2: FGD と Tetris の2本を1つのコマンドで流
// すと、同じ形の記録が2つ残る）。どちらの1行目も input.rho が指定した値を
// 持ち、scheduler.profile でどちらのスケジューラで動かしたかが区別できる。
func TestRun_WritesOneRecordFilePerSchedulerToRealOutputDir(t *testing.T) {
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
	}, &stderr, nil, func() (string, error) { return "fake-reference-commit", nil })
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
		h := readHeader(t, filepath.Join(outDir, e.Name()))
		if h.Input.Rho != 0.03 {
			t.Errorf("input.rho = %v, want 0.03", h.Input.Rho)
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

// このコマンドが書いた記録を、集計のコマンド（aggregate/aggregate.py）が
// そのまま読んで報告にできる。記録を書く側と読む側は別の言語なので、ヘッダの
// 項目の名前（aggregate.py の parse_record が必須で読む input.*・execution.*・
// scheduler.profile）が食い違っても、どちらかのテストだけでは落ちない。報告の
// 予測の節ができることまで確かめ、ヘッダの scheduler.profile（FGD/Tetris）が
// 読み側に届いていることを見る（units/U07.md: run() は scheduler.profile が
// ちょうど FGD と Tetris のとき報告を書く）。
func TestRun_WritesRecordAggregateCanTurnIntoReport(t *testing.T) {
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
	}, &stderr, nil, func() (string, error) { return "fake-reference-commit", nil })
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}

	// aggregate.py は PEP723 のインラインスクリプトなので、uv が依存を解決
	// して流す。uv が無ければこの境目の検査が静かに消えるので、飛ばさずに
	// 落とす。
	aggregate, err := filepath.Abs(filepath.Join("..", "..", "aggregate", "aggregate.py"))
	if err != nil {
		t.Fatalf("failed to resolve aggregate.py's path: %v", err)
	}
	cmd := exec.Command("uv", "run", aggregate,
		"--records-dir="+recordsDir, "--output-dir="+reportDir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("aggregate.py could not read the record this command wrote: %v (output: %s)", err, out)
	}

	report, err := os.ReadFile(filepath.Join(reportDir, "report.md"))
	if err != nil {
		t.Fatalf("failed to read the report aggregate.py wrote: %v", err)
	}
	if !strings.Contains(string(report), "## 予測") {
		t.Errorf("report has no predictions section:\n%s", report)
	}
}

// このコマンドが書いた記録を、断片化率の時系列のコマンド（cmd/fragrate）が
// そのまま読んで系列にできる。fragrate は、記録のヘッダと、記録が
// register_node で登録する GPU ノード（名前・GPUの枚数・CPUの容量）を、
// 自分の --nodes/--pods/--seed/--rho/--shrink から組み立て直した入力の版と
// 照合する（round1・round2 レビューの correctness Must）。照合する側の
// 組み立て方が本物の記録の書き方と食い違っていても、手書きの記録を使う
// cmd/fragrate のテストだけでは落ちないので、ここで本物の記録に通す。
func TestRun_WritesRecordFragrateCanTurnIntoAFragmentationSeries(t *testing.T) {
	nodesPath := writeTempCSV(t, "nodes.csv", runTestNodesCSV)
	podsPath := writeTempCSV(t, runTestPodsFile, runTestPodsCSV)
	recordsDir := t.TempDir()

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
		"--seed=1",
		"--shrink=1.0",
		"--rho=0.03",
		"--iterations=1",
		"--out=" + recordsDir,
	}, &stderr, nil, func() (string, error) { return "fake-reference-commit", nil })
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	entries, err := os.ReadDir(recordsDir)
	if err != nil {
		t.Fatalf("failed to read output dir: %v", err)
	}
	if len(entries) == 0 {
		t.Fatalf("no record file was written")
	}

	// fragrate は別のコマンド（別の main パッケージ）なので、本番と同じ形の
	// 引数で go run から動かす。--seed/--rho/--shrink/--nodes/--pods は、
	// 上の run に渡したものと同じでなければならない。
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("failed to resolve the repository root: %v", err)
	}
	outputPath := filepath.Join(t.TempDir(), "fragmentation.csv")
	cmd := exec.Command("go", "run", "./cmd/fragrate",
		"--nodes="+nodesPath,
		"--pods="+podsPath,
		"--seed=1",
		"--shrink=1.0",
		"--rho=0.03",
		"--record="+filepath.Join(recordsDir, entries[0].Name()),
		"--output="+outputPath,
	)
	cmd.Dir = repoRoot
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("fragrate could not read the record this command wrote: %v (output: %s)", err, out)
	}

	series, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("failed to read the series fragrate wrote: %v", err)
	}
	lines := strings.Split(strings.TrimRight(string(series), "\n"), "\n")
	if len(lines) < 2 {
		t.Errorf("series has %d line(s), want a header and at least one time point:\n%s", len(lines), series)
	}
}

// Pod の CSV のパスが存在しないときは、終了コードが0でなく、記録のファイルは
// 1つもできない。
func TestRun_FailsWhenPodsPathDoesNotExist(t *testing.T) {
	nodesPath := writeTempCSV(t, "nodes.csv", runTestNodesCSV)
	outDir := t.TempDir()

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=/no/such/file.csv",
		"--out=" + outDir,
	}, &stderr, nil, func() (string, error) { return "fake-reference-commit", nil })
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
	podsPath := writeTempCSV(t, runTestPodsFile, runTestPodsCSV)
	outDir := t.TempDir()

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=/no/such/file.csv",
		"--pods=" + podsPath,
		"--out=" + outDir,
	}, &stderr, nil, func() (string, error) { return "fake-reference-commit", nil })
	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	entries, err := os.ReadDir(outDir)
	if err == nil && len(entries) != 0 {
		t.Errorf("record files = %v, want none", entries)
	}
}

// initTempGitRepo creates a git repository with one commit in a temporary
// directory, makes it the test's working directory, and returns that commit.
// referenceCommit() asks git about the working directory it runs in, so the
// contract tests below need a repository of their own: this repository's own
// tree gets dirty while work is in progress, which would decide the answer
// for them.
func initTempGitRepo(t *testing.T) (dir, headCommit string) {
	t.Helper()
	dir = t.TempDir()
	t.Chdir(dir)

	if err := os.WriteFile(filepath.Join(dir, "tracked.txt"), []byte("first\n"), 0o644); err != nil {
		t.Fatalf("failed to write tracked.txt: %v", err)
	}
	// user.name/user.email と commit.gpgsign はコマンドごとに渡し、
	// 開発者自身の git の設定に依存したり、それでブロックされたりしないよう
	// にする。
	for _, args := range [][]string{
		{"-c", "init.defaultBranch=main", "init", "--quiet"},
		{"add", "tracked.txt"},
		{
			"-c", "user.name=run test", "-c", "user.email=test@example.com",
			"-c", "commit.gpgsign=false", "commit", "--quiet", "-m", "first",
		},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v (output: %s)", args, err, out)
		}
	}

	revParse := exec.Command("git", "rev-parse", "HEAD")
	revParse.Dir = dir
	out, err := revParse.Output()
	if err != nil {
		t.Fatalf("git rev-parse HEAD failed: %v", err)
	}
	return dir, strings.TrimSpace(string(out))
}

// 本物の git に問い合わせる経路（ビルド情報に vcs.revision が無い、
// "go run ./cmd/run" という普段の動かし方で通る経路）で、作業ツリーが
// コミットと同じなら、記録の1行目のコミットは HEAD をそのまま名乗る。
func TestReferenceCommit_UsesGitHeadWhenTreeIsClean(t *testing.T) {
	_, head := initTempGitRepo(t)

	commit, err := referenceCommit()
	if err != nil {
		t.Fatalf("referenceCommit() failed: %v", err)
	}
	if commit != head {
		t.Errorf("commit = %q, want %q (git rev-parse HEAD of the clean repository)", commit, head)
	}
}

// 同じ経路で、作業ツリーが汚れていれば "-dirty" が付く。記録が、実際に動いた
// ツリーと違うコミットを名乗らないため。
func TestReferenceCommit_MarksDirtyWhenGitTreeIsDirty(t *testing.T) {
	dir, head := initTempGitRepo(t)
	if err := os.WriteFile(filepath.Join(dir, "tracked.txt"), []byte("changed\n"), 0o644); err != nil {
		t.Fatalf("failed to dirty tracked.txt: %v", err)
	}

	commit, err := referenceCommit()
	if err != nil {
		t.Fatalf("referenceCommit() failed: %v", err)
	}
	if commit != head+"-dirty" {
		t.Errorf("commit = %q, want %q", commit, head+"-dirty")
	}
}

// 同じ経路で、HEAD そのものを git に聞けなかったら失敗する。コミットを
// 名乗れないまま記録を書くと、どのツリーが動いたのか分からない記録ができる
// ためである。
func TestReferenceCommit_FailsWhenGitCannotTellTheHeadCommit(t *testing.T) {
	// git init していない一時フォルダでは git rev-parse HEAD が
	// "not a git repository" で失敗する。initTempGitRepo は呼ばない。
	t.Chdir(t.TempDir())

	commit, err := referenceCommit()
	if err == nil {
		t.Fatalf("referenceCommit() = %q, want an error", commit)
	}
	if !strings.Contains(err.Error(), "git rev-parse HEAD failed") {
		t.Errorf("error = %q, want it to say that git rev-parse HEAD failed", err)
	}
}

// 同じ経路で、HEAD は取れても作業ツリーが汚れているかを git に聞けなかったら、
// クリーンな木と決めつけずに失敗する。"-dirty" の付かないコミットは、実際に
// 動いたツリーがコミットと同じだという主張だからである。
func TestReferenceCommit_FailsWhenGitCannotTellWhetherTreeIsDirty(t *testing.T) {
	dir, _ := initTempGitRepo(t)
	// .git/index の中身を壊すと、git status --porcelain だけが失敗し
	// （index file smaller than expected）、git rev-parse HEAD は成功する。
	// 権限ではなく中身を壊すので、root で流しても同じになる。
	if err := os.WriteFile(filepath.Join(dir, ".git", "index"), []byte("garbage-not-an-index"), 0o644); err != nil {
		t.Fatalf("failed to corrupt .git/index: %v", err)
	}

	commit, err := referenceCommit()
	if err == nil {
		t.Fatalf("referenceCommit() = %q, want an error", commit)
	}
	if !strings.Contains(err.Error(), "git rev-parse HEAD succeeded") {
		t.Errorf("error = %q, want it to say that git rev-parse HEAD succeeded", err)
	}
}

// runWithSchedulers runs the entry on the openb-shaped CSVs checked into the
// repository, passing schedulers to --schedulers, and returns the record file
// names in the order the records were created (each name ends with the
// creation time in nanoseconds, "...-iteration1-<ns>.jsonl") and their headers.
func runWithSchedulers(t *testing.T, schedulers string) (names []string, headers []recordHeader) {
	t.Helper()
	outDir := t.TempDir()
	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + filepath.Join("..", "..", "testdata", "openb", "openb_node_list_all_node.csv"),
		"--pods=" + filepath.Join("..", "..", "testdata", "openb", "openb_pod_list_default.csv"),
		"--seed=1",
		"--shrink=1.0",
		"--rho=0.03",
		"--iterations=1",
		"--schedulers=" + schedulers,
		"--out=" + outDir,
	}, &stderr, nil, func() (string, error) { return "fake-reference-commit", nil })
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
		headers = append(headers, readHeader(t, filepath.Join(outDir, e.Name())))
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
