//go:build integration

package runner

import (
	"github.com/pfnet/kube-scheduler-evaluator-reference/internal/gitrepo"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReferenceCommit_UsesGitHeadWhenTreeIsClean(t *testing.T) {
	_, head := gitrepo.Init(t)

	commit, err := ReferenceCommit()
	if err != nil {
		t.Fatalf("ReferenceCommit() failed: %v", err)
	}
	if commit != head {
		t.Errorf("commit = %q, want %q (git rev-parse HEAD of the clean repository)", commit, head)
	}
}

func TestReferenceCommit_MarksDirtyWhenGitTreeIsDirty(t *testing.T) {
	dir, head := gitrepo.Init(t)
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

func TestReferenceCommit_FailsWhenGitCannotTellTheHeadCommit(t *testing.T) {
	t.Chdir(t.TempDir())

	commit, err := ReferenceCommit()
	if err == nil {
		t.Fatalf("ReferenceCommit() = %q, want an error", commit)
	}
	if !strings.Contains(err.Error(), "git rev-parse HEAD failed") {
		t.Errorf("error = %q, want it to say that git rev-parse HEAD failed", err)
	}
}

func TestReferenceCommit_FailsWhenGitCannotTellWhetherTreeIsDirty(t *testing.T) {
	dir, _ := gitrepo.Init(t)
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
