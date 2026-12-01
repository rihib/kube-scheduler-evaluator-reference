package runner

import (
	"runtime/debug"
	"testing"
)

// ビルド情報に vcs.revision があれば、それを reference のコミットとして使う。
func TestReferenceCommitFrom_UsesVCSRevisionWhenPresent(t *testing.T) {
	commit, found := referenceCommitFrom(&debug.BuildInfo{
		Settings: []debug.BuildSetting{{Key: "vcs.revision", Value: "abc123"}},
	})
	if !found || commit != "abc123" {
		t.Errorf("got (%q, %v), want (\"abc123\", true)", commit, found)
	}
}

// vcs.revision が無ければ（go test のバイナリなど）、呼び出し元が git に
// フォールバックできるよう found = false を返す。
func TestReferenceCommitFrom_ReportsNotFoundWithoutVCSRevision(t *testing.T) {
	commit, found := referenceCommitFrom(&debug.BuildInfo{})
	if found {
		t.Errorf("got (%q, true), want found = false so the caller falls back to git", commit)
	}
}

// vcs.modified が true なら、汚れた作業ツリーから作られたバイナリだと分かる
// よう、コミットに "-dirty" を付ける。
func TestReferenceCommitFrom_MarksDirtyWhenVCSModified(t *testing.T) {
	commit, found := referenceCommitFrom(&debug.BuildInfo{
		Settings: []debug.BuildSetting{
			{Key: "vcs.revision", Value: "abc123"},
			{Key: "vcs.modified", Value: "true"},
		},
	})
	if !found || commit != "abc123-dirty" {
		t.Errorf("got (%q, %v), want (\"abc123-dirty\", true)", commit, found)
	}
}

// git に問い合わせる経路では、git status --porcelain が空なら、
// git rev-parse HEAD のコミットをそのまま使う。
func TestReferenceCommitFromGit_UsesCommitWhenTreeIsClean(t *testing.T) {
	if got := referenceCommitFromGit("abc123\n", ""); got != "abc123" {
		t.Errorf("got %q, want %q", got, "abc123")
	}
}

// 同じ経路でも、作業ツリーが汚れていれば（git status --porcelain に行があれば）
// "-dirty" を付ける。ビルド情報に vcs.revision が無い形（go run や、
// Makefile の go build）が普段の動かし方なので、この経路が付けないと、
// 汚れたツリーの記録が汚れていないコミットを名乗る。
func TestReferenceCommitFromGit_MarksDirtyWhenTreeIsDirty(t *testing.T) {
	if got := referenceCommitFromGit("abc123\n", " M cmd/run/main.go\n"); got != "abc123-dirty" {
		t.Errorf("got %q, want %q", got, "abc123-dirty")
	}
}
