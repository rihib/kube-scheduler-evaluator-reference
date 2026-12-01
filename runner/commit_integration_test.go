//go:build integration

package runner

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// initTempGitRepo creates a git repository with one commit in a temporary
// directory, makes it the test's working directory, and returns that commit.
// ReferenceCommit() asks git about the working directory it runs in, so the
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
// "go run" という普段の動かし方で通る経路）で、作業ツリーが
// コミットと同じなら、記録の1行目のコミットは HEAD をそのまま名乗る。
func TestReferenceCommit_UsesGitHeadWhenTreeIsClean(t *testing.T) {
	_, head := initTempGitRepo(t)

	commit, err := ReferenceCommit()
	if err != nil {
		t.Fatalf("ReferenceCommit() failed: %v", err)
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

	commit, err := ReferenceCommit()
	if err != nil {
		t.Fatalf("ReferenceCommit() failed: %v", err)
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

	commit, err := ReferenceCommit()
	if err == nil {
		t.Fatalf("ReferenceCommit() = %q, want an error", commit)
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

	commit, err := ReferenceCommit()
	if err == nil {
		t.Fatalf("ReferenceCommit() = %q, want an error", commit)
	}
	if !strings.Contains(err.Error(), "git rev-parse HEAD succeeded") {
		t.Errorf("error = %q, want it to say that git rev-parse HEAD succeeded", err)
	}
}
