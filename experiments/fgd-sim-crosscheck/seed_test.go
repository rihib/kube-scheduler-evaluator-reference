package main

import (
	"bytes"
	"context"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
)

type fakeProcesses struct {
	mu      sync.Mutex
	started []command
}

func (f *fakeProcesses) Run(_ context.Context, c command) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.started = append(f.started, c)
	return nil
}

func (f *fakeProcesses) commands(path string, firstArg string) []command {
	f.mu.Lock()
	defer f.mu.Unlock()
	var found []command
	for _, c := range f.started {
		if c.Path == path && (firstArg == "" || (len(c.Args) > 0 && c.Args[0] == firstArg)) {
			found = append(found, c)
		}
	}
	return found
}

func flagValue(args []string, name string) (string, bool) {
	for i, a := range args {
		if value, ok := strings.CutPrefix(a, name+"="); ok {
			return value, true
		}
		if a == name && i+1 < len(args) {
			return args[i+1], true
		}
	}
	return "", false
}

func hasArg(args []string, want string) bool {
	for _, a := range args {
		if a == want {
			return true
		}
	}
	return false
}

func seedArgs(t *testing.T, outDir string, extra ...string) []string {
	t.Helper()
	nodesPath, podsPath := smallInput(t)
	return append([]string{
		"--nodes=" + nodesPath, "--pods=" + podsPath, "--seed=43", "--out-dir=" + outDir,
		"--original-simulator=/simulators/original", "--fork-simulator=/simulators/fork", "--fork-commit=fork-commit",
		"--bin-dir=/bin", "--aggregate=/reference/aggregate/aggregate.py", "--report-text=/reference/report.json",
	}, extra...)
}

func runSeedWith(t *testing.T, fake processStarter, outDir string, extra ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := runSeed(seedArgs(t, outDir, extra...), &stdout, &stderr, fake)
	return code, stdout.String(), stderr.String()
}

func TestRunSeed_RunsTwelveSchedulersInTheEvaluatorWithTheSeedAndLogsTheScoresOfTheFiveThatBreakTiesByName(t *testing.T) {
	fake := &fakeProcesses{}

	code, _, stderr := runSeedWith(t, fake, filepath.Join(t.TempDir(), "seed-43"))

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	runs := fake.commands("/bin/xc", "run")
	scored := map[string]bool{}
	var names []string
	for _, c := range runs {
		list, ok := flagValue(c.Args, "--schedulers")
		if !ok || strings.Contains(list, ",") {
			t.Fatalf("run %v: --schedulers = %q, want one scheduler", c.Args, list)
		}
		names = append(names, list)
		if got, _ := flagValue(c.Args, "--seed"); got != "43" {
			t.Errorf("run of %s: --seed = %q, want 43", list, got)
		}
		_, logged := flagValue(c.Args, "--scheduler-log-verbosity")
		scored[list] = logged
	}
	sort.Strings(names)
	wantNames := []string{
		"alibaba-name-order", "alibaba-random", "bestfit", "bestfit-random-tie-break", "dotprod", "dotprod-random-tie-break",
		"fgd", "fgd-random-tie-break", "gpuclustering", "gpuclustering-random-tie-break", "gpupacking", "gpupacking-random-tie-break",
	}
	if strings.Join(names, " ") != strings.Join(wantNames, " ") {
		t.Fatalf("schedulers run in the evaluator = %v, want %v", names, wantNames)
	}
	for _, name := range []string{"fgd", "bestfit", "dotprod", "gpupacking", "gpuclustering"} {
		if !scored[name] {
			t.Errorf("%s: run without the score-logging verbosity", name)
		}
		delete(scored, name)
	}
	for name, logged := range scored {
		if logged {
			t.Errorf("%s: run with the score-logging verbosity, want only the five that break ties by name and have a score plugin of their own", name)
		}
	}
}
