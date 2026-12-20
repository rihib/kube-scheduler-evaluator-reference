package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type seedFixtures struct {
	binDir     string
	aggregate  string
	reportText string
}

var fixtures seedFixtures

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "seed-fixtures")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fixtures = seedFixtures{binDir: filepath.Join(dir, "bin"), aggregate: filepath.Join(dir, "aggregate.py"), reportText: filepath.Join(dir, "report.json")}
	if err := os.MkdirAll(fixtures.binDir, 0o755); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	for _, name := range []string{"xc", "fragrate", "namerank", "tierate"} {
		if err := os.WriteFile(filepath.Join(fixtures.binDir, name), []byte("#!/bin/sh\n"), 0o755); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	for _, path := range []string{fixtures.aggregate, fixtures.reportText} {
		if err := os.WriteFile(path, nil, 0o644); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

func fixedNow() time.Time { return time.Date(2026, 12, 20, 3, 4, 5, 0, time.UTC) }

func binTool(name string) string { return filepath.Join(fixtures.binDir, name) }

type fakeProcesses struct {
	mu         sync.Mutex
	started    []command
	running    int
	maxRunning int
	hold       <-chan struct{}
	failFirst  error
	runsSeen   int
	stdout     map[string]string
	effect     func(command) error
}

func isOneOfTheTwentyFourRuns(c command) bool {
	return c.Path == "/simulators/original" || c.Path == "/simulators/fork" || (c.Path == binTool("xc") && len(c.Args) > 0 && c.Args[0] == "run")
}

func (f *fakeProcesses) Run(_ context.Context, c command) error {
	f.mu.Lock()
	f.started = append(f.started, c)
	f.running++
	f.maxRunning = max(f.maxRunning, f.running)
	hold := f.hold
	failing := false
	if isOneOfTheTwentyFourRuns(c) {
		f.runsSeen++
		failing = f.runsSeen == 1 && f.failFirst != nil
	}
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.running--
		f.mu.Unlock()
	}()
	if failing {
		return f.failFirst
	}
	if c.StdoutPath != "" {
		if err := os.WriteFile(c.StdoutPath, []byte(f.stdout[c.Path]), 0o644); err != nil {
			return err
		}
	}
	if c.StderrPath != "" && c.StderrPath != c.StdoutPath {
		if err := os.WriteFile(c.StderrPath, nil, 0o644); err != nil {
			return err
		}
	}
	if hold != nil && isOneOfTheTwentyFourRuns(c) {
		<-hold
	}
	if err := fakeWorld(c); err != nil {
		return err
	}
	if f.effect != nil {
		return f.effect(c)
	}
	return nil
}

func (f *fakeProcesses) startedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	count := 0
	for _, c := range f.started {
		if isOneOfTheTwentyFourRuns(c) {
			count++
		}
	}
	return count
}

func (f *fakeProcesses) runningNow() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.running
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
		"--bin-dir=" + fixtures.binDir, "--aggregate=" + fixtures.aggregate, "--report-text=" + fixtures.reportText,
	}, extra...)
}

func runSeedWith(t *testing.T, fake processStarter, outDir string, extra ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := run(append([]string{"seed"}, seedArgs(t, outDir, extra...)...), &stdout, &stderr, nil, nil, fake, fixedNow)
	return code, stdout.String(), stderr.String()
}

func TestRunSeed_RunsTwelveSchedulersInTheEvaluatorWithTheSeedAndLogsTheScoresOfTheFiveThatBreakTiesByName(t *testing.T) {
	fake := &fakeProcesses{}

	code, _, stderr := runSeedWith(t, fake, filepath.Join(t.TempDir(), "seed-43"))

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	runs := fake.commands(binTool("xc"), "run")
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

func TestRunSeed_RunsAtMostTheGivenNumberOfRunsAtTheSameTimeAndFourByDefault(t *testing.T) {
	for _, tc := range []struct {
		name  string
		extra []string
		want  int
	}{
		{"default", nil, 4},
		{"two", []string{"--parallel=2"}, 2},
		{"one", []string{"--parallel=1"}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			release := make(chan struct{})
			fake := &fakeProcesses{hold: release}
			done := make(chan int, 1)
			go func() {
				code, _, _ := runSeedWith(t, fake, filepath.Join(t.TempDir(), "seed-43"), tc.extra...)
				done <- code
			}()

			deadline := time.Now().Add(2 * time.Second)
			for fake.runningNow() < tc.want && time.Now().Before(deadline) {
				time.Sleep(5 * time.Millisecond)
			}
			time.Sleep(100 * time.Millisecond)
			if got := fake.runningNow(); got != tc.want {
				t.Errorf("runs at the same time while every run is held = %d, want %d", got, tc.want)
			}
			close(release)
			select {
			case code := <-done:
				if code != 0 {
					t.Errorf("exit code = %d, want 0", code)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("runSeed did not return after the runs were released")
			}
			if fake.maxRunning != tc.want {
				t.Errorf("the most runs at the same time = %d, want %d", fake.maxRunning, tc.want)
			}
		})
	}
}

func TestRunSeed_StopsStartingRunsWhenOneFailsWaitsForTheOneRunningAndReturnsTheFailure(t *testing.T) {
	release := make(chan struct{})
	fake := &fakeProcesses{hold: release, failFirst: errors.New("the first run exited with status 1")}
	type result struct {
		code   int
		stderr string
	}
	done := make(chan result, 1)
	go func() {
		code, _, stderr := runSeedWith(t, fake, filepath.Join(t.TempDir(), "seed-43"), "--parallel=2")
		done <- result{code, stderr}
	}()
	deadline := time.Now().Add(2 * time.Second)
	for fake.startedCount() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)

	if got := fake.startedCount(); got != 2 {
		t.Errorf("runs started after the first one failed while the second was still running = %d, want 2 (no new run)", got)
	}
	select {
	case <-done:
		t.Fatal("runSeed returned while a run was still running")
	default:
	}
	close(release)
	var got result
	select {
	case got = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("runSeed did not return after the running run finished")
	}

	if got.code != 1 {
		t.Errorf("exit code = %d, want 1 (stderr: %s)", got.code, got.stderr)
	}
	if !strings.Contains(got.stderr, "the first run exited with status 1") {
		t.Errorf("stderr = %q, want the failure of the run", got.stderr)
	}
	if started := fake.startedCount(); started != 2 {
		t.Errorf("runs started = %d, want 2", started)
	}
}

func TestRunSeed_SendsTheOutputOfEveryRunToItsOwnFileUnderTheSeedsDirectoryAndMakesTheDirectoriesTheRunsWriteTo(t *testing.T) {
	fake := &fakeProcesses{}
	outDir := filepath.Join(t.TempDir(), "seed-43")

	code, _, stderr := runSeedWith(t, fake, outDir)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	for _, c := range fake.commands(binTool("xc"), "run") {
		name, _ := flagValue(c.Args, "--schedulers")
		if want := filepath.Join(outDir, "log", "evaluator-"+name+".out"); c.StdoutPath != want {
			t.Errorf("%s: evaluator stdout = %q, want %q", name, c.StdoutPath, want)
		}
		if want := filepath.Join(outDir, "log", "evaluator-"+name+".stderr"); c.StderrPath != want {
			t.Errorf("%s: evaluator stderr = %q, want %q", name, c.StderrPath, want)
		}
		records, _ := flagValue(c.Args, "--out")
		if want := filepath.Join(outDir, "evaluator", name); records != want {
			t.Errorf("%s: records are written to %q, want %q", name, records, want)
		}
		requireDirectory(t, records)
	}
	for _, executable := range []string{"/simulators/original", "/simulators/fork"} {
		for _, c := range fake.commands(executable, "") {
			simulatorOut, _ := flagValue(c.Args, "-d")
			name := filepath.Base(simulatorOut)
			if want := filepath.Join(outDir, "original", name); simulatorOut != want {
				t.Errorf("%s: original simulator output = %q, want %q", name, simulatorOut, want)
			}
			want := filepath.Join(outDir, "log", "original-"+name+".out")
			if c.StdoutPath != want || c.StderrPath != want {
				t.Errorf("%s: original simulator stdout and stderr = %q and %q, want both %q", name, c.StdoutPath, c.StderrPath, want)
			}
			requireDirectory(t, simulatorOut)
		}
	}
}

func requireDirectory(t *testing.T, path string) {
	t.Helper()
	if info, err := os.Stat(path); err != nil || !info.IsDir() {
		t.Errorf("%s is not a directory (err: %v)", path, err)
	}
}

func TestRunSeed_WritesTheMachineTheRunsAreStartedOnBesideTheRecordsBeforeStartingThem(t *testing.T) {
	fake := &fakeProcesses{stdout: map[string]string{"uname": "Darwin test-host 27.2.0 arm64\n"}}
	outDir := filepath.Join(t.TempDir(), "seed-43")

	code, _, stderr := runSeedWith(t, fake, outDir)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	machine, err := os.ReadFile(filepath.Join(outDir, "machine.txt"))
	if err != nil {
		t.Fatalf("no machine.txt: %v", err)
	}
	for _, want := range []string{"captured_at_utc: 2026-12-20T03:04:05Z\n", "uname: Darwin test-host 27.2.0 arm64\n", "goos: " + runtime.GOOS + "\n", "goarch: " + runtime.GOARCH + "\n", "ncpu: " + strconv.Itoa(runtime.NumCPU()) + "\n"} {
		if !strings.Contains(string(machine), want) {
			t.Errorf("machine.txt lacks %q:\n%s", want, machine)
		}
	}
	if first := fake.started[0].Path; first != "uname" {
		t.Errorf("the first process started = %q, want uname (the machine is described before any run starts)", first)
	}
}

func TestRunSeed_RefusesWithoutStartingAnythingWhenAFlagCannotMakeARun(t *testing.T) {
	otherDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(otherDir, "nodes.yaml"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	emptyBin := t.TempDir()
	usedOutDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(usedOutDir, "earlier-result.txt"), []byte("kept"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		extra   []string
		replace map[string]string
		outDir  string
		noUV    bool
		want    string
	}{
		{name: "parallel 0", extra: []string{"--parallel=0"}, want: "--parallel"},
		{name: "no output directory", replace: map[string]string{"--out-dir": ""}, want: "--out-dir"},
		{name: "no original simulator", replace: map[string]string{"--original-simulator": ""}, want: "--original-simulator"},
		{name: "no fork simulator", replace: map[string]string{"--fork-simulator": ""}, want: "--fork-simulator"},
		{name: "no fork commit", replace: map[string]string{"--fork-commit": ""}, want: "--fork-commit"},
		{name: "no bin directory", replace: map[string]string{"--bin-dir": ""}, want: "--bin-dir"},
		{name: "an aggregate.py that does not exist", replace: map[string]string{"--aggregate": "/nonexistent/aggregate.py"}, want: "--aggregate"},
		{name: "a report text that does not exist", replace: map[string]string{"--report-text": "/nonexistent/report.json"}, want: "--report-text"},
		{name: "a bin directory without xc", replace: map[string]string{"--bin-dir": emptyBin}, want: filepath.Join(emptyBin, "xc")},
		{name: "no uv on the PATH", noUV: true, want: "uv"},
		{name: "node and pod files in different folders", extra: []string{"--nodes=" + filepath.Join(otherDir, "nodes.yaml")}, want: "same folder"},
		{name: "an output directory that has earlier results", outDir: usedOutDir, want: usedOutDir},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.noUV {
				t.Setenv("PATH", t.TempDir())
			}
			fake := &fakeProcesses{}
			outDir := tc.outDir
			if outDir == "" {
				outDir = filepath.Join(t.TempDir(), "seed-43")
			}
			args := seedArgs(t, outDir, tc.extra...)
			for i, a := range args {
				name, _, _ := strings.Cut(a, "=")
				if value, ok := tc.replace[name]; ok {
					args[i] = name + "=" + value
				}
			}
			var stdout, stderr bytes.Buffer
			finished := make(chan int, 1)
			go func() { finished <- run(append([]string{"seed"}, args...), &stdout, &stderr, nil, nil, fake, fixedNow) }()
			var code int
			select {
			case code = <-finished:
			case <-time.After(3 * time.Second):
				t.Fatal("runSeed did not return")
			}

			if code != 2 {
				t.Errorf("exit code = %d, want 2 (stderr: %s)", code, stderr.String())
			}
			if !strings.Contains(stderr.String(), tc.want) {
				t.Errorf("stderr = %q, want it to name %q", stderr.String(), tc.want)
			}
			if got := len(fake.started); got != 0 {
				t.Errorf("processes started = %d, want none", len(fake.started))
			}
		})
	}
}

func TestRunSeed_CountsTheTiesOfTheFiveLoggedRunsFromTheirCompleteLogsThenCompressesTheLogs(t *testing.T) {
	outDir := filepath.Join(t.TempDir(), "seed-43")
	var mu sync.Mutex
	logAtCountTime := map[string]string{}
	fake := &fakeProcesses{effect: func(c command) error {
		switch {
		case c.Path == binTool("xc") && c.Args[0] == "run" && c.StderrPath != "":
			name, _ := flagValue(c.Args, "--schedulers")
			return os.WriteFile(c.StderrPath, []byte("kube-scheduler log of "+name+"\n"), 0o644)
		case c.Path == binTool("tierate"):
			logPath, _ := flagValue(c.Args, "--log")
			scorer, _ := flagValue(c.Args, "--scorer")
			content, err := os.ReadFile(logPath)
			if err != nil {
				return err
			}
			mu.Lock()
			logAtCountTime[scorer] = string(content)
			mu.Unlock()
			output, _ := flagValue(c.Args, "--output")
			return os.WriteFile(output, []byte("tie rate of "+scorer), 0o644)
		}
		return nil
	}}

	code, _, stderr := runSeedWith(t, fake, outDir)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	counted := map[string]string{"fgd": "FGDScore", "bestfit": "BestFitScore", "dotprod": "DotProductScore", "gpupacking": "GpuPackingScore", "gpuclustering": "GpuClusteringScore"}
	profiles := map[string]string{"fgd": "FGD", "bestfit": "BestFit", "dotprod": "DotProd", "gpupacking": "GpuPacking", "gpuclustering": "GpuClustering"}
	if got := len(fake.commands(binTool("tierate"), "")); got != len(counted) {
		t.Errorf("tierate runs = %d, want %d", got, len(counted))
	}
	for name, scorer := range counted {
		wantLog := "kube-scheduler log of " + name + "\n"
		if got := logAtCountTime[scorer]; got != wantLog {
			t.Errorf("%s: the log when its ties were counted = %q, want the whole log %q", name, got, wantLog)
		}
		if _, err := os.Stat(filepath.Join(outDir, "tie-rates", "evaluator", profiles[name]+".csv")); err != nil {
			t.Errorf("%s: no tie rate file: %v", name, err)
		}
		compressed := filepath.Join(outDir, "log", "evaluator-"+name+".stderr.gz")
		if got := gunzipped(t, compressed); got != wantLog {
			t.Errorf("%s: the compressed log = %q, want %q", name, got, wantLog)
		}
		if _, err := os.Stat(filepath.Join(outDir, "log", "evaluator-"+name+".stderr")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s: the uncompressed log is still there (err: %v)", name, err)
		}
	}
	if exists(filepath.Join(outDir, "log", "evaluator-alibaba-random.stderr.gz")) {
		t.Errorf("a run that was not logged at the score-logging verbosity has a compressed log")
	}
}

func gunzipped(t *testing.T, path string) string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Errorf("failed to open %s: %v", path, err)
		return ""
	}
	defer f.Close()
	r, err := gzip.NewReader(f)
	if err != nil {
		t.Errorf("%s is not gzip: %v", path, err)
		return ""
	}
	content, err := io.ReadAll(r)
	if err != nil {
		t.Errorf("failed to read %s: %v", path, err)
	}
	return string(content)
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func isASimulator(c command) bool {
	return c.Path == "/simulators/original" || c.Path == "/simulators/fork"
}

func writeFileInFolder(path, content string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, []byte(content), 0o644)
}

// fakeWorld makes the processes leave what the real ones leave: the original simulator's log and pod snapshot,
// and one record in the folder of each run and each conversion.
func fakeWorld(c command) error {
	switch {
	case isASimulator(c):
		out, _ := flagValue(c.Args, "-d")
		if err := writeFileInFolder(filepath.Join(out, "log-0123abcd.log"), "log of "+filepath.Base(out)); err != nil {
			return err
		}
		return writeFileInFolder(filepath.Join(out, "snapshot", "yaml", "InitSchedule", "pod-snapshot.yaml"), "snapshot of "+filepath.Base(out))
	case c.Path == binTool("xc") && (c.Args[0] == "run" || c.Args[0] == "convert"):
		out, _ := flagValue(c.Args, "--out")
		return writeFileInFolder(filepath.Join(out, "record.jsonl"), "")
	case c.Path == binTool("xc") && c.Args[0] == "compare":
		return compareSummary(nil)(c)
	}
	return nil
}

func TestRunSeed_ConvertsEachOriginalSimulatorsOutputIntoItsOwnFolderWithTheCommitItWasBuiltFromAndTheSeed(t *testing.T) {
	fake := &fakeProcesses{}
	outDir := filepath.Join(t.TempDir(), "seed-43")

	code, _, stderr := runSeedWith(t, fake, outDir)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	forked := map[string]bool{
		"alibaba-random": true, "fgd-random-tie-break": true, "bestfit-random-tie-break": true, "dotprod-random-tie-break": true,
		"gpupacking-random-tie-break": true, "gpuclustering-random-tie-break": true,
	}
	converts := fake.commands(binTool("xc"), "convert")
	if len(converts) != 12 {
		t.Fatalf("conversions = %d, want 12", len(converts))
	}
	for _, c := range converts {
		name, _ := flagValue(c.Args, "--scheduler")
		wantCommit := defaultOriginalSimulatorCommit
		if forked[name] {
			wantCommit = "fork-commit"
		}
		if got, _ := flagValue(c.Args, "--original-commit"); got != wantCommit {
			t.Errorf("%s: --original-commit = %q, want %q", name, got, wantCommit)
		}
		simulatorOut := filepath.Join(outDir, "original", name)
		if got, _ := flagValue(c.Args, "--log"); got != filepath.Join(simulatorOut, "log-0123abcd.log") {
			t.Errorf("%s: --log = %q, want the log the simulator wrote", name, got)
		}
		if got, _ := flagValue(c.Args, "--snapshot"); got != filepath.Join(simulatorOut, "snapshot", "yaml", "InitSchedule", "pod-snapshot.yaml") {
			t.Errorf("%s: --snapshot = %q, want the pod snapshot the simulator wrote", name, got)
		}
		if got, _ := flagValue(c.Args, "--out"); got != filepath.Join(outDir, "original-records", name) {
			t.Errorf("%s: --out = %q, want the folder of this scheduler's converted record", name, got)
		}
		if got, _ := flagValue(c.Args, "--seed"); got != "43" {
			t.Errorf("%s: --seed = %q, want 43 (the record's header names the seed)", name, got)
		}
		nodesPath, podsPath := smallInput(t)
		if got, _ := flagValue(c.Args, "--nodes"); got != nodesPath {
			t.Errorf("%s: --nodes = %q, want %q", name, got, nodesPath)
		}
		if got, _ := flagValue(c.Args, "--pods"); got != podsPath {
			t.Errorf("%s: --pods = %q, want %q", name, got, podsPath)
		}
	}
}

var deterministicProfiles = []string{"BestFit", "DotProd", "FGD", "GpuClustering", "GpuPacking", "NameOrder"}

func compareSummary(mismatches map[string]string) func(command) error {
	return func(c command) error {
		if c.Path != binTool("xc") || c.Args[0] != "compare" {
			return nil
		}
		var out strings.Builder
		var failure error
		for _, profile := range deterministicProfiles {
			if first, mismatched := mismatches[profile]; mismatched {
				fmt.Fprintf(&out, "%s: compared 12079 records, 12000 matched\n%s: first mismatch: %s\n", profile, profile, first)
				failure = errors.New("exit status 1")
			} else {
				fmt.Fprintf(&out, "%s: compared 12079 records, 12079 matched\n", profile)
			}
		}
		if err := os.WriteFile(c.StdoutPath, []byte(out.String()), 0o644); err != nil {
			return err
		}
		return failure
	}
}

func TestRunSeed_ComparesTheRecordsOfTheSixSchedulersThatDoNotUseRandomNumbersAndWritesWhetherTheyMatched(t *testing.T) {
	fake := &fakeProcesses{}
	outDir := filepath.Join(t.TempDir(), "seed-43")

	code, stdout, stderr := runSeedWith(t, fake, outDir)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	compares := fake.commands(binTool("xc"), "compare")
	if len(compares) != 1 {
		t.Fatalf("compare runs = %d, want 1", len(compares))
	}
	for flag, environment := range map[string]string{"--evaluator-dir": "evaluator", "--original-dir": "original"} {
		dir, _ := flagValue(compares[0].Args, flag)
		if want := filepath.Join(outDir, "compare", environment); dir != want {
			t.Errorf("%s = %q, want %q", flag, dir, want)
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("failed to list %s: %v", dir, err)
		}
		var names []string
		for _, e := range entries {
			names = append(names, strings.TrimSuffix(e.Name(), ".jsonl"))
		}
		if strings.Join(names, " ") != strings.Join(deterministicProfiles, " ") {
			t.Errorf("records compared in %s = %v, want %v (the six schedulers whose two environments are expected to agree)", dir, names, deterministicProfiles)
		}
	}
	if compares[0].StdoutPath != filepath.Join(outDir, "compare.txt") {
		t.Errorf("compare output goes to %q, want %q", compares[0].StdoutPath, filepath.Join(outDir, "compare.txt"))
	}
	var match map[string]struct {
		Compared      int    `json:"compared"`
		Matched       int    `json:"matched"`
		FirstMismatch string `json:"first_mismatch"`
	}
	content, err := os.ReadFile(filepath.Join(outDir, "record-match.json"))
	if err != nil {
		t.Fatalf("no record-match.json: %v", err)
	}
	if err := json.Unmarshal(content, &match); err != nil {
		t.Fatalf("record-match.json is not the JSON the aggregation reads: %v\n%s", err, content)
	}
	if len(match) != 6 || match["FGD"].Compared != 12079 || match["FGD"].Matched != 12079 || match["FGD"].FirstMismatch != "" {
		t.Errorf("record-match.json = %s, want six schedulers with 12079 compared and matched", content)
	}
	if !strings.Contains(stdout, "FGD: compared 12079 records, 12079 matched") {
		t.Errorf("stdout = %q, want it to say how many records of each scheduler matched", stdout)
	}
}

func TestRunSeed_ReportsTheFirstMismatchOfASchedulerWhoseRecordsDifferAndStillReturnsSuccess(t *testing.T) {
	fake := &fakeProcesses{effect: compareSummary(map[string]string{"BestFit": "record 13 chose node n2, want n1"})}
	outDir := filepath.Join(t.TempDir(), "seed-43")

	code, stdout, stderr := runSeedWith(t, fake, outDir)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0: the runs are done and the mismatch is a result (stderr: %s)", code, stderr)
	}
	content, err := os.ReadFile(filepath.Join(outDir, "record-match.json"))
	if err != nil {
		t.Fatalf("no record-match.json: %v", err)
	}
	for _, want := range []string{`"matched": 12000`, `"first_mismatch": "record 13 chose node n2, want n1"`} {
		if !strings.Contains(string(content), want) {
			t.Errorf("record-match.json lacks %s:\n%s", want, content)
		}
	}
	if !strings.Contains(stdout, "BestFit: first mismatch: record 13 chose node n2, want n1") {
		t.Errorf("stdout = %q, want the first mismatch of BestFit", stdout)
	}
}

func TestRunSeed_FailsWhenCompareFailsWithoutSayingHowManyRecordsMatched(t *testing.T) {
	fake := &fakeProcesses{effect: func(c command) error {
		if c.Path == binTool("xc") && c.Args[0] == "compare" {
			return errors.Join(os.WriteFile(c.StdoutPath, nil, 0o644), errors.New("exit status 1"))
		}
		return nil
	}}

	code, _, stderr := runSeedWith(t, fake, filepath.Join(t.TempDir(), "seed-43"))

	if code != 1 {
		t.Errorf("exit code = %d, want 1 (stderr: %s)", code, stderr)
	}
	if !strings.Contains(stderr, "compare") {
		t.Errorf("stderr = %q, want it to name the failed compare", stderr)
	}
}

func TestRunSeed_FindsWhereTheSixSchedulersChoicesStoodInTheNameOrderInTheRecordsOfBothEnvironments(t *testing.T) {
	fake := &fakeProcesses{}
	outDir := filepath.Join(t.TempDir(), "seed-43")

	code, _, stderr := runSeedWith(t, fake, outDir)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	wantRecords := map[string]string{}
	for environment, recordsDir := range map[string]string{"evaluator": "evaluator", "original-simulator": "original-records"} {
		for profile, name := range map[string]string{
			"FGD": "fgd", "Random": "alibaba-random", "BestFit": "bestfit", "DotProd": "dotprod", "GpuPacking": "gpupacking", "GpuClustering": "gpuclustering",
		} {
			wantRecords[filepath.Join(outDir, "rank", environment, profile+".csv")] = filepath.Join(outDir, recordsDir, name, "record.jsonl")
		}
	}
	got := map[string]string{}
	for _, c := range fake.commands(binTool("namerank"), "") {
		output, _ := flagValue(c.Args, "--output")
		got[output], _ = flagValue(c.Args, "--record")
	}
	for output, record := range wantRecords {
		if got[output] != record {
			t.Errorf("%s was found from %q, want %q", output, got[output], record)
		}
	}
	if len(got) != len(wantRecords) {
		t.Errorf("namerank runs = %d, want %d (FGD, Random and the four, in each environment): %v", len(got), len(wantRecords), got)
	}
}

func TestRunSeed_AggregatesAllTwentyFourRecordsWithTheTieRatesTheRanksTheRecordMatchAndTheMachineIntoTheSeedsReport(t *testing.T) {
	outDir := filepath.Join(t.TempDir(), "seed-43")
	var atAggregation []string
	fake := &fakeProcesses{stdout: map[string]string{"uname": "Darwin test-host\n"}, effect: func(c command) error {
		if c.Path == "uv" {
			dir, _ := flagValue(c.Args, "--records-dir")
			entries, err := os.ReadDir(dir)
			if err != nil {
				return err
			}
			for _, e := range entries {
				atAggregation = append(atAggregation, e.Name())
			}
		}
		return nil
	}}

	code, _, stderr := runSeedWith(t, fake, outDir)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	if got := len(fake.commands(binTool("fragrate"), "")); got != 24 {
		t.Errorf("fragrate runs = %d, want 24", got)
	}
	for _, c := range fake.commands(binTool("fragrate"), "") {
		output, _ := flagValue(c.Args, "--output")
		if filepath.Dir(output) != filepath.Join(outDir, "all-frag") {
			t.Errorf("fragrate writes %s, want it under %s", output, filepath.Join(outDir, "all-frag"))
		}
		if record := strings.TrimSuffix(filepath.Base(output), ".csv") + ".jsonl"; !slices.Contains(atAggregation, record) {
			t.Errorf("fragrate writes %s, want a series named after a record the aggregation reads (%v)", output, atAggregation)
		}
	}
	aggregates := fake.commands("uv", "run")
	if len(aggregates) != 1 {
		t.Fatalf("aggregation runs = %d, want 1", len(aggregates))
	}
	aggregate := aggregates[0]
	if !hasArg(aggregate.Args, fixtures.aggregate) {
		t.Errorf("aggregation = %v, want it to run aggregate.py", aggregate.Args)
	}
	for flag, want := range map[string]string{
		"--records-dir": "all-records", "--fragmentation-dir": "all-frag", "--tie-rate-dir": "tie-rates", "--rank-dir": "rank",
		"--record-match": "record-match.json", "--output-dir": "report",
	} {
		if got, _ := flagValue(aggregate.Args, flag); got != filepath.Join(outDir, want) {
			t.Errorf("aggregation %s = %q, want %q", flag, got, filepath.Join(outDir, want))
		}
	}
	if got, _ := flagValue(aggregate.Args, "--report-text"); got != fixtures.reportText {
		t.Errorf("aggregation --report-text = %q, want the one given", got)
	}
	var records int
	for _, name := range atAggregation {
		if strings.HasSuffix(name, ".jsonl") {
			records++
		}
	}
	if records != 24 {
		t.Errorf("records in the folder at aggregation time = %d, want 24 (%v)", records, atAggregation)
	}
	if !slices.Contains(atAggregation, "machine.txt") {
		t.Errorf("the records' folder has no machine.txt at aggregation time: %v", atAggregation)
	}
	for _, want := range []string{"evaluator-fgd.jsonl", "original-simulator-alibaba-random.jsonl"} {
		if !slices.Contains(atAggregation, want) {
			t.Errorf("the records' folder lacks %s: %v", want, atAggregation)
		}
	}
}

func TestRunSeed_PassesEveryPathToTheProcessesAsAnAbsolutePathBecauseTheOriginalSimulatorRunsInItsOwnDirectory(t *testing.T) {
	fake := &fakeProcesses{}
	nodesPath, podsPath := smallInput(t)
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	relative := func(p string) string {
		rel, err := filepath.Rel(cwd, p)
		if err != nil {
			t.Fatal(err)
		}
		return rel
	}
	outDir := t.TempDir()
	var stdout, stderr bytes.Buffer

	code := run(append([]string{"seed"}, []string{
		"--nodes=" + relative(nodesPath), "--pods=" + relative(podsPath), "--seed=43", "--out-dir=" + relative(filepath.Join(outDir, "seed-43")),
		"--original-simulator=/simulators/original", "--fork-simulator=/simulators/fork", "--fork-commit=fork-commit",
		"--bin-dir=" + fixtures.binDir, "--aggregate=" + fixtures.aggregate, "--report-text=" + fixtures.reportText,
	}...), &stdout, &stderr, nil, nil, fake, fixedNow)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	for _, c := range fake.commands("/simulators/original", "") {
		for _, flag := range []string{"-d", "-f", "-y"} {
			if value, _ := flagValue(c.Args, flag); !filepath.IsAbs(value) {
				t.Errorf("%s = %q, want an absolute path", flag, value)
			}
		}
	}
	for _, c := range fake.commands(binTool("xc"), "run") {
		for _, flag := range []string{"--nodes", "--pods", "--out"} {
			if value, _ := flagValue(c.Args, flag); !filepath.IsAbs(value) {
				t.Errorf("run %s = %q, want an absolute path", flag, value)
			}
		}
	}
}

func TestRunSeed_ReturnsTheFailuresOfEveryRunThatWasRunningWhenOneFailed(t *testing.T) {
	release := make(chan struct{})
	fake := &fakeProcesses{hold: release, effect: func(c command) error {
		if isOneOfTheTwentyFourRuns(c) {
			return fmt.Errorf("%s exited with status 1", c.Path)
		}
		return nil
	}}
	done := make(chan string, 1)
	go func() {
		_, _, stderr := runSeedWith(t, fake, filepath.Join(t.TempDir(), "seed-43"), "--parallel=2")
		done <- stderr
	}()
	deadline := time.Now().Add(2 * time.Second)
	for fake.startedCount() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	close(release)
	var stderr string
	select {
	case stderr = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("runSeed did not return")
	}

	for _, want := range []string{binTool("xc") + " exited with status 1", "/simulators/original exited with status 1"} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr = %q, want it to name the failure %q", stderr, want)
		}
	}
}

func TestRunSeed_FailsNamingTheFolderWhenAnOriginalSimulatorLeftNoLog(t *testing.T) {
	fake := &fakeProcesses{effect: func(c command) error {
		if isASimulator(c) {
			out, _ := flagValue(c.Args, "-d")
			logs, _ := filepath.Glob(filepath.Join(out, "log-*.log"))
			for _, log := range logs {
				if err := os.Remove(log); err != nil {
					return err
				}
			}
		}
		return nil
	}}
	outDir := filepath.Join(t.TempDir(), "seed-43")

	code, _, stderr := runSeedWith(t, fake, outDir)

	if code != 1 {
		t.Errorf("exit code = %d, want 1 (stderr: %s)", code, stderr)
	}
	if !strings.Contains(stderr, filepath.Join(outDir, "original")) || !strings.Contains(stderr, "log-*.log") {
		t.Errorf("stderr = %q, want it to name the folder without the original simulator's log", stderr)
	}
}

func TestRunSeed_KeepsTheRawLogAndFailsWhenCountingTiesFails(t *testing.T) {
	fake := &fakeProcesses{effect: func(c command) error {
		if c.Path == binTool("tierate") {
			return errors.New("tierate exited with status 1")
		}
		return nil
	}}
	outDir := filepath.Join(t.TempDir(), "seed-43")

	code, _, stderr := runSeedWith(t, fake, outDir, "--parallel=1")

	if code != 1 {
		t.Errorf("exit code = %d, want 1 (stderr: %s)", code, stderr)
	}
	if !strings.Contains(stderr, "tierate exited with status 1") {
		t.Errorf("stderr = %q, want the failure of tierate", stderr)
	}
	raw := fake.commands(binTool("tierate"), "")
	if len(raw) == 0 {
		t.Fatal("tierate was not started")
	}
	log, _ := flagValue(raw[0].Args, "--log")
	if !exists(log) || exists(log+".gz") {
		t.Errorf("raw log %s exists = %v, compressed exists = %v, want the raw log kept and not compressed", log, exists(log), exists(log+".gz"))
	}
}

func TestRunSeed_ExitsWithOneAndNamesTheLogOfTheRunThatExitedWithANonZeroStatus(t *testing.T) {
	failing := filepath.Join(t.TempDir(), "failing-simulator")
	if err := os.WriteFile(failing, []byte("#!/bin/sh\necho the simulator broke\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	outDir := filepath.Join(t.TempDir(), "seed-43")
	var stdout, stderr bytes.Buffer

	code := run(append([]string{"seed"}, seedArgs(t, outDir, "--original-simulator="+failing, "--fork-simulator="+failing, "--parallel=1")...), &stdout, &stderr, nil, nil, nil, nil)

	if code != 1 {
		t.Errorf("exit code = %d, want 1 (stderr: %s)", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), filepath.Join(outDir, "log", "original-")) {
		t.Errorf("stderr = %q, want it to name the log of the failed run", stderr.String())
	}
	logs, _ := filepath.Glob(filepath.Join(outDir, "log", "original-*.out"))
	if len(logs) == 0 {
		t.Fatal("no log of an original simulator run")
	}
	written, err := os.ReadFile(logs[0])
	if err != nil || !strings.Contains(string(written), "the simulator broke") {
		t.Errorf("log %s = %q (%v), want what the simulator wrote", logs[0], written, err)
	}
}

func TestRunSeed_RunsOnlyTheChosenSchedulersInTheOriginalSimulatorAndStopsAfterConvertingTheirOutput(t *testing.T) {
	fake := &fakeProcesses{}
	outDir := filepath.Join(t.TempDir(), "seed-43")

	code, _, stderr := runSeedWith(t, fake, outDir, "--schedulers=fgd-random-tie-break,bestfit-random-tie-break", "--only-original-simulator")

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	var policies []string
	for _, c := range fake.commands("/simulators/fork", "") {
		from, to := indexOf(c.Args, "-f"), indexOf(c.Args, "-tune")
		policies = append(policies, strings.Join(c.Args[from+2:to], " "))
	}
	sort.Strings(policies)
	wantPolicies := []string{"-BestFit 1000 --tie-break random", "-FGD 1000 -gpusel FGD -dimext share -norm max --tie-break random"}
	if !slices.Equal(policies, wantPolicies) {
		t.Errorf("fork simulator runs = %v, want %v", policies, wantPolicies)
	}
	if got := len(fake.commands("/simulators/original", "")); got != 0 {
		t.Errorf("original simulator runs = %d, want 0", got)
	}
	if got := len(fake.commands(binTool("xc"), "run")); got != 0 {
		t.Errorf("evaluator runs = %d, want 0 with --only-original-simulator", got)
	}
	if got := len(fake.commands(binTool("xc"), "convert")); got != 2 {
		t.Errorf("conversions = %d, want 2", got)
	}
	for _, later := range []string{"compare"} {
		if got := len(fake.commands(binTool("xc"), later)); got != 0 {
			t.Errorf("xc %s ran %d times, want 0 after a partial seed", later, got)
		}
	}
	if got := len(fake.commands("uv", "")); got != 0 {
		t.Errorf("aggregate.py ran %d times, want 0 after a partial seed", got)
	}
}

func TestRunSeed_RunsTheChosenSchedulersInTheEvaluatorToo(t *testing.T) {
	fake := &fakeProcesses{}

	code, _, stderr := runSeedWith(t, fake, filepath.Join(t.TempDir(), "seed-43"), "--schedulers=fgd-random-tie-break")

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	runs := fake.commands(binTool("xc"), "run")
	if len(runs) != 1 {
		t.Fatalf("evaluator runs = %d, want 1", len(runs))
	}
	if got, _ := flagValue(runs[0].Args, "--schedulers"); got != "fgd-random-tie-break" {
		t.Errorf("--schedulers = %q, want fgd-random-tie-break", got)
	}
	if got := len(fake.commands("/simulators/fork", "")); got != 1 {
		t.Errorf("fork simulator runs = %d, want 1", got)
	}
}

func TestRunSeed_StopsAfterConvertingWhenOnlyTheSchedulersAreChosen(t *testing.T) {
	fake := &fakeProcesses{}

	code, _, stderr := runSeedWith(t, fake, filepath.Join(t.TempDir(), "seed-43"), "--schedulers=fgd-random-tie-break")

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	if got := len(fake.commands(binTool("xc"), "convert")); got != 1 {
		t.Errorf("conversions = %d, want 1", got)
	}
	if got := len(fake.commands(binTool("xc"), "compare")); got != 0 {
		t.Errorf("xc compare ran %d times, want 0 after a partial seed", got)
	}
	if got := len(fake.commands(binTool("namerank"), "")); got != 0 {
		t.Errorf("namerank ran %d times, want 0 after a partial seed", got)
	}
	if got := len(fake.commands("uv", "")); got != 0 {
		t.Errorf("aggregate.py ran %d times, want 0 after a partial seed", got)
	}
}

func TestRunSeed_RunsOnlyTheOriginalSimulatorSideAndStopsAfterConvertingWhenOnlyThatIsAsked(t *testing.T) {
	fake := &fakeProcesses{}

	code, _, stderr := runSeedWith(t, fake, filepath.Join(t.TempDir(), "seed-43"), "--only-original-simulator")

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	simulatorRuns := len(fake.commands("/simulators/original", "")) + len(fake.commands("/simulators/fork", ""))
	if simulatorRuns != 12 {
		t.Errorf("original simulator and fork runs = %d, want 12", simulatorRuns)
	}
	if got := len(fake.commands(binTool("xc"), "run")); got != 0 {
		t.Errorf("evaluator runs = %d, want 0 with --only-original-simulator", got)
	}
	if got := len(fake.commands(binTool("xc"), "convert")); got != 12 {
		t.Errorf("conversions = %d, want 12", got)
	}
	if got := len(fake.commands(binTool("xc"), "compare")); got != 0 {
		t.Errorf("xc compare ran %d times, want 0 after a partial seed", got)
	}
	if got := len(fake.commands(binTool("namerank"), "")); got != 0 {
		t.Errorf("namerank ran %d times, want 0 after a partial seed", got)
	}
	if got := len(fake.commands("uv", "")); got != 0 {
		t.Errorf("aggregate.py ran %d times, want 0 after a partial seed", got)
	}
}

func TestRunSeed_RefusesANameThatIsNotOneOfTheTwelveSchedulers(t *testing.T) {
	fake := &fakeProcesses{}

	code, _, stderr := runSeedWith(t, fake, filepath.Join(t.TempDir(), "seed-43"), "--schedulers=fgd-random-tie-break,nonsense")

	if code != 2 {
		t.Errorf("exit code = %d, want 2", code)
	}
	if !strings.Contains(stderr, "nonsense") {
		t.Errorf("stderr = %q, want it to name nonsense", stderr)
	}
	if len(fake.started) != 0 {
		t.Errorf("processes started = %d, want none", len(fake.started))
	}
}
