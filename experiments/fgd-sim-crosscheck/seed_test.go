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

func TestRunSeed_RunsTheTwelveSchedulersInTheOriginalSimulatorWithTheSeedAndTheFlagsTheShippedResultsUsed(t *testing.T) {
	fake := &fakeProcesses{}
	nodesPath, _ := smallInput(t)

	code, _, stderr := runSeedWith(t, fake, filepath.Join(t.TempDir(), "seed-43"))

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	want := map[string]string{
		"-FGD 1000 -gpusel FGD -dimext share -norm max": "/simulators/original",
		"-gpusel best":  "/simulators/original",
		"-BestFit 1000": "/simulators/original",
		"-DotProd 1000 -gpusel best -dimext merge -norm max": "/simulators/original",
		"-GpuPacking 1000":            "/simulators/original",
		"-GpuClustering 1000":         "/simulators/original",
		"-Random 1000 -gpusel random": "/simulators/fork",
		"-FGD 1000 -gpusel FGD -dimext share -norm max --tie-break random":      "/simulators/fork",
		"-BestFit 1000 --tie-break random":                                      "/simulators/fork",
		"-DotProd 1000 -gpusel best -dimext merge -norm max --tie-break random": "/simulators/fork",
		"-GpuPacking 1000 --tie-break random":                                   "/simulators/fork",
		"-GpuClustering 1000 --tie-break random":                                "/simulators/fork",
	}
	got := map[string]string{}
	for _, executable := range []string{"/simulators/original", "/simulators/fork"} {
		for _, c := range fake.commands(executable, "") {
			from, to := indexOf(c.Args, "-f"), indexOf(c.Args, "-tune")
			if from < 0 || to < 0 || from+2 > to {
				t.Fatalf("%s %v: no -f <input> followed by the policy and -tune", executable, c.Args)
			}
			if input := c.Args[from+1]; input != filepath.Dir(nodesPath) {
				t.Errorf("%s %v: -f = %s, want the folder of the node and pod files %s", executable, c.Args, input, filepath.Dir(nodesPath))
			}
			policy := strings.Join(c.Args[from+2:to], " ")
			got[policy] = executable
			if tune, _ := flagValue(c.Args, "-tune"); tune != "1.3" {
				t.Errorf("%s: -tune = %q, want 1.3", policy, tune)
			}
			if seed, _ := flagValue(c.Args, "-tuneseed"); seed != "43" {
				t.Errorf("%s: -tuneseed = %q, want 43", policy, seed)
			}
			if !hasArg(c.Args, "--shuffle-pod=true") || !hasArg(c.Args, "-e") || !hasArg(c.Args, "-b") {
				t.Errorf("%s: %v lacks --shuffle-pod=true, -e or -b", policy, c.Args)
			}
		}
	}
	for policy, executable := range want {
		if got[policy] != executable {
			t.Errorf("policy %q ran in %q, want %q", policy, got[policy], executable)
		}
	}
	if len(got) != len(want) {
		t.Errorf("original simulator runs = %d, want %d: %v", len(got), len(want), got)
	}
}

func indexOf(args []string, want string) int {
	for i, a := range args {
		if a == want {
			return i
		}
	}
	return -1
}
