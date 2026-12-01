package runner

import (
	"fmt"
	"os/exec"
	"runtime/debug"
	"strings"
)

// referenceCommitFrom reports reference's own commit out of one build
// information value, when it carries one. found is false in a "go test"
// binary, which does not carry a vcs.revision even though nothing is wrong
// with the build info. When the build was made from a dirty working tree
// (vcs.modified), "-dirty" is appended so the record's header does not name
// a commit whose tree does not match what actually ran.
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

// referenceCommitFromGit reports reference's own commit out of git's own
// answers: "git rev-parse HEAD" for the commit, and "git status --porcelain"
// for whether the working tree is dirty, in which case "-dirty" is appended
// just as referenceCommitFrom does for a dirty build. Git is asked whenever
// build info carries no vcs.revision, which is the normal case for how an
// experiment is run ("go run ./experiments/<name>": only passing a package
// path to "go build" embeds vcs information), so this is the path that usually
// decides whether the record's header names a dirty tree.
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
	// Asked separately because "git rev-parse HEAD" says nothing about
	// uncommitted changes; failing here instead of assuming a clean tree,
	// since a record naming a commit without "-dirty" is a claim about which
	// tree actually ran.
	status, err := exec.Command("git", "status", "--porcelain").Output()
	if err != nil {
		return "", fmt.Errorf("git rev-parse HEAD succeeded, but git status --porcelain failed, so whether the tree is dirty is unknown: %w", err)
	}
	return referenceCommitFromGit(string(out), string(status)), nil
}
