package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/experiments/fgd-sim-crosscheck/scenario"
)

type command struct {
	Path       string
	Args       []string
	StdoutPath string
	StderrPath string
}

type processStarter interface {
	Run(ctx context.Context, c command) error
}

type seedFlags struct {
	input         inputFlags
	outDir        string
	binDir        string
	aggregatePath string
	reportText    string

	originalSimulator string
	forkSimulator     string
	originalCommit    string
	forkCommit        string
	parallel          int
	schedulers        string
	onlyOriginal      bool
}

const defaultOriginalSimulatorCommit = "8f3d6417353c5083c6d56617f255fadd8dc306bc"

func runSeed(args []string, stdout, stderr io.Writer, starter processStarter, now func() time.Time) int {
	flags := flag.NewFlagSet("fgd-sim-crosscheck seed", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var f seedFlags
	f.input.register(flags)
	flags.StringVar(&f.outDir, "out-dir", "", "directory the records, logs and reports of this seed are written to")
	flags.StringVar(&f.binDir, "bin-dir", "", "directory of the built xc, fragrate, namerank and tierate")
	flags.StringVar(&f.aggregatePath, "aggregate", "aggregate/aggregate.py", "path to aggregate.py")
	flags.StringVar(&f.reportText, "report-text", "experiments/fgd-sim-crosscheck/report.json", "path to the report text JSON")
	flags.StringVar(&f.originalSimulator, "original-simulator", "", "executable of the original simulator at the commit --original-commit, taking the flags of its generate_config_and_run.py")
	flags.StringVar(&f.forkSimulator, "fork-simulator", "", "executable of the original simulator's fork that can break ties at random, taking the same flags")
	flags.StringVar(&f.originalCommit, "original-commit", defaultOriginalSimulatorCommit, "commit of the original simulator --original-simulator was built from")
	flags.StringVar(&f.forkCommit, "fork-commit", "", "commit of the fork --fork-simulator was built from")
	flags.IntVar(&f.parallel, "parallel", 4, "the most runs to run at the same time")
	flags.StringVar(&f.schedulers, "schedulers", "", "comma-separated names of the schedulers to run (default: all twelve); with it the seed stops after converting the original simulator's output")
	flags.BoolVar(&f.onlyOriginal, "only-original-simulator", false, "run only the original simulator's side of the chosen schedulers; the seed stops after converting its output")
	if err := flags.Parse(args); err != nil {
		return 2
	}

	if err := f.validate(); err != nil {
		fmt.Fprintf(stderr, "seed: %v\n", err)
		return 2
	}
	if err := f.makePathsAbsolute(); err != nil {
		fmt.Fprintf(stderr, "seed: %v\n", err)
		return 2
	}
	ctx := context.Background()
	steps := []func() error{
		func() error { return os.MkdirAll(f.logDir(), 0o755) },
		func() error { return f.describeMachine(ctx, starter, now) },
		func() error { return f.runAll(ctx, starter) },
		func() error { return f.convertOriginals(ctx, starter) },
	}
	stepsNeedingAllRuns := []func() error{
		func() error { return f.compareRecords(ctx, starter, stdout) },
		func() error { return f.rankChoices(ctx, starter) },
		func() error { return f.aggregate(ctx, starter) },
	}
	if !f.isPartial() {
		steps = append(steps, stepsNeedingAllRuns...)
	}
	for _, step := range steps {
		if err := step(); err != nil {
			fmt.Fprintf(stderr, "seed: %v\n", err)
			return 1
		}
	}
	return 0
}

func (f *seedFlags) isPartial() bool { return f.schedulers != "" || f.onlyOriginal }

func (f *seedFlags) chosenNames() []string { return strings.Split(f.schedulers, ",") }

func (f *seedFlags) chosenSchedulers() []seedScheduler {
	if f.schedulers == "" {
		return seedSchedulers()
	}
	names := f.chosenNames()
	var chosen []seedScheduler
	for _, s := range seedSchedulers() {
		if slices.Contains(names, s.name) {
			chosen = append(chosen, s)
		}
	}
	return chosen
}

func (f *seedFlags) convertOriginals(ctx context.Context, starter processStarter) error {
	for _, s := range f.chosenSchedulers() {
		simulatorOut := f.originalOutputDir(s)
		logs, err := filepath.Glob(filepath.Join(simulatorOut, "log-*.log"))
		if err != nil {
			return err
		}
		if len(logs) != 1 {
			return fmt.Errorf("%s has %d log-*.log files, want exactly 1 (the original simulator's log)", simulatorOut, len(logs))
		}
		commit := f.originalCommit
		if s.fork {
			commit = f.forkCommit
		}
		convert := command{Path: filepath.Join(f.binDir, "xc"), Args: append(f.inputArgs("convert"),
			"--log="+logs[0], "--snapshot="+filepath.Join(simulatorOut, "snapshot", "yaml", "InitSchedule", "pod-snapshot.yaml"),
			"--scheduler="+s.name, "--original-commit="+commit, "--out="+f.convertedRecordsDir(s),
		)}
		if err := starter.Run(ctx, convert); err != nil {
			return err
		}
	}
	return nil
}

func (f *seedFlags) rankChoices(ctx context.Context, starter processStarter) error {
	for _, s := range seedSchedulers() {
		if !s.ranked {
			continue
		}
		for _, e := range f.environments(s) {
			record, err := onlyRecord(e.recordsDir)
			if err != nil {
				return err
			}
			rank := command{Path: filepath.Join(f.binDir, "namerank"), Args: []string{
				"--record=" + record, "--output=" + filepath.Join(f.outDir, "rank", e.name, s.profile+".csv"),
			}}
			if err := starter.Run(ctx, rank); err != nil {
				return err
			}
		}
	}
	return nil
}

func (f *seedFlags) aggregate(ctx context.Context, starter processStarter) error {
	allRecords := filepath.Join(f.outDir, "all-records")
	allFrag := filepath.Join(f.outDir, "all-frag")
	for _, dir := range []string{allRecords, allFrag} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	for _, s := range seedSchedulers() {
		for _, e := range f.environments(s) {
			record, err := onlyRecord(e.recordsDir)
			if err != nil {
				return err
			}
			stem := e.name + "-" + s.name
			if err := os.Symlink(record, filepath.Join(allRecords, stem+".jsonl")); err != nil {
				return err
			}
			series := command{Path: filepath.Join(f.binDir, "fragrate"), Args: []string{"--record=" + record, "--output=" + filepath.Join(allFrag, stem+".csv")}}
			if err := starter.Run(ctx, series); err != nil {
				return err
			}
		}
	}
	if err := os.Symlink(filepath.Join(f.outDir, "machine.txt"), filepath.Join(allRecords, "machine.txt")); err != nil {
		return err
	}
	return starter.Run(ctx, command{Path: "uv", Args: []string{
		"run", "--quiet", f.aggregatePath,
		"--records-dir=" + allRecords, "--fragmentation-dir=" + allFrag,
		"--tie-rate-dir=" + filepath.Join(f.outDir, "tie-rates"), "--rank-dir=" + filepath.Join(f.outDir, "rank"),
		"--record-match=" + filepath.Join(f.outDir, "record-match.json"), "--report-text=" + f.reportText,
		"--output-dir=" + filepath.Join(f.outDir, "report"),
	}})
}

type schedulerEnvironment struct {
	name       string
	recordsDir string
}

func (f *seedFlags) environments(s seedScheduler) []schedulerEnvironment {
	return []schedulerEnvironment{
		{scenario.EnvironmentEvaluator, f.evaluatorRecordsDir(s)},
		{scenario.EnvironmentOriginalSimulator, f.convertedRecordsDir(s)},
	}
}

func (f *seedFlags) makePathsAbsolute() error {
	for _, path := range []*string{&f.input.nodesPath, &f.input.podsPath, &f.outDir, &f.binDir, &f.aggregatePath, &f.reportText} {
		abs, err := filepath.Abs(*path)
		if err != nil {
			return err
		}
		*path = abs
	}
	return nil
}

func (f *seedFlags) validate() error {
	if f.parallel < 1 {
		return fmt.Errorf("--parallel must be at least 1, got %d", f.parallel)
	}
	if f.schedulers != "" {
		var known []string
		for _, s := range seedSchedulers() {
			known = append(known, s.name)
		}
		for _, name := range f.chosenNames() {
			if !slices.Contains(known, name) {
				return fmt.Errorf("--schedulers: %q is not one of %s", name, strings.Join(known, ", "))
			}
		}
	}
	for _, required := range []struct{ name, value string }{
		{"--out-dir", f.outDir}, {"--original-simulator", f.originalSimulator}, {"--fork-simulator", f.forkSimulator},
		{"--fork-commit", f.forkCommit}, {"--bin-dir", f.binDir},
	} {
		if required.value == "" {
			return fmt.Errorf("%s is required", required.name)
		}
	}
	required := []struct{ flag, path string }{{"--aggregate", f.aggregatePath}, {"--report-text", f.reportText}}
	for _, tool := range []string{"xc", "fragrate", "namerank", "tierate"} {
		required = append(required, struct{ flag, path string }{"--bin-dir", filepath.Join(f.binDir, tool)})
	}
	for _, r := range required {
		if _, err := os.Stat(r.path); err != nil {
			return fmt.Errorf("%s: %s is needed to finish the seed: %w", r.flag, r.path, err)
		}
	}
	if _, err := exec.LookPath("uv"); err != nil {
		return fmt.Errorf("uv is needed to run aggregate.py: %w", err)
	}
	if filepath.Dir(f.input.nodesPath) != filepath.Dir(f.input.podsPath) {
		return fmt.Errorf("--nodes and --pods must be in the same folder, which the original simulator reads both from: %s and %s", f.input.nodesPath, f.input.podsPath)
	}
	entries, err := os.ReadDir(f.outDir)
	if err == nil && len(entries) > 0 {
		return fmt.Errorf("--out-dir %s already has files; a new seed's results go to an empty or new directory", f.outDir)
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}
