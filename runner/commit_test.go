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
