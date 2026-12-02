// Package gitrepo gives tests a git repository of their own to run in.
package gitrepo

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Init creates a git repository with one commit in a temporary directory, makes it the
// test's working directory, and returns its path and that commit. Code that asks git
// about the working directory it runs in needs a repository whose state the test
// controls: this repository's own tree is dirty while work is in progress.
func Init(t *testing.T) (dir, headCommit string) {
	t.Helper()
	dir = t.TempDir()
	t.Chdir(dir)

	if err := os.WriteFile(filepath.Join(dir, "tracked.txt"), []byte("first\n"), 0o644); err != nil {
		t.Fatalf("failed to write tracked.txt: %v", err)
	}
	// user.name/user.email and commit.gpgsign are passed per command so the
	// developer's own git configuration neither matters nor blocks the commit.
	for _, args := range [][]string{
		{"-c", "init.defaultBranch=main", "init", "--quiet"},
		{"add", "tracked.txt"},
		{
			"-c", "user.name=test", "-c", "user.email=test@example.com",
			"-c", "commit.gpgsign=false", "commit", "--quiet", "-m", "first",
		},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v (output: %s)", args, err, out)
		}
	}

	out, err := exec.Command("git", "-C", dir, "rev-parse", "HEAD").Output()
	if err != nil {
		t.Fatalf("git rev-parse HEAD failed: %v", err)
	}
	return dir, strings.TrimSpace(string(out))
}
