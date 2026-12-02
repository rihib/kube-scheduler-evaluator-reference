package runner

import (
	"fmt"
	"os/exec"
	"runtime/debug"
	"strings"
)

func referenceCommitFrom(info *debug.BuildInfo) (commit string, found bool) {
	var modified bool
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			commit, found = s.Value, true
		case "vcs.modified":
			modified = s.Value == "true"
		}
	}
	if !found {
		return "", false
	}
	if modified {
		commit += "-dirty"
	}
	return commit, true
}

func referenceCommitFromGit(revParseOut, statusOut string) string {
	commit := strings.TrimSpace(revParseOut)
	if strings.TrimSpace(statusOut) != "" {
		commit += "-dirty"
	}
	return commit
}

// ReferenceCommit returns reference's own commit, the same way
// record.EvaluatorVersion does for the evaluator module: build info's
// vcs.revision when available, falling back to asking git directly when it
// is not. Only passing a package path to "go build" embeds vcs information,
// so the git fallback is the path an experiment takes when run the normal
// way, with "go run"; a "go test" binary takes it too.
func ReferenceCommit() (string, error) {
	if info, ok := debug.ReadBuildInfo(); ok {
		if commit, found := referenceCommitFrom(info); found {
			return commit, nil
		}
	}
	out, err := exec.Command("git", "rev-parse", "HEAD").Output()
	if err != nil {
		return "", fmt.Errorf("build info has no usable vcs.revision, and git rev-parse HEAD failed: %w", err)
	}
	status, err := exec.Command("git", "status", "--porcelain").Output()
	if err != nil {
		return "", fmt.Errorf("git rev-parse HEAD succeeded, but git status --porcelain failed, so whether the tree is dirty is unknown: %w", err)
	}
	return referenceCommitFromGit(string(out), string(status)), nil
}
