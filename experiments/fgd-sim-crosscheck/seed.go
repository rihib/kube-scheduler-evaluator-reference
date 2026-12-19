package main

import (
	"compress/gzip"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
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
}

const defaultOriginalSimulatorCommit = "8f3d6417353c5083c6d56617f255fadd8dc306bc"

func runSeed(args []string, stdout, stderr io.Writer, starter processStarter, now func() time.Time) int {
	fs := flag.NewFlagSet("fgd-sim-crosscheck seed", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var f seedFlags
	f.input.register(fs)
	fs.StringVar(&f.outDir, "out-dir", "", "directory the records, logs and reports of this seed are written to")
	fs.StringVar(&f.binDir, "bin-dir", "", "directory of the built xc, fragrate, namerank and tierate")
	fs.StringVar(&f.aggregatePath, "aggregate", "aggregate/aggregate.py", "path to aggregate.py")
	fs.StringVar(&f.reportText, "report-text", "experiments/fgd-sim-crosscheck/report.json", "path to the report text JSON")
	fs.StringVar(&f.originalSimulator, "original-simulator", "", "executable of the original simulator at the commit --original-commit, taking the flags of its generate_config_and_run.py")
	fs.StringVar(&f.forkSimulator, "fork-simulator", "", "executable of the original simulator's fork that can break ties at random, taking the same flags")
	fs.StringVar(&f.originalCommit, "original-commit", defaultOriginalSimulatorCommit, "commit of the original simulator --original-simulator was built from")
	fs.StringVar(&f.forkCommit, "fork-commit", "", "commit of the fork --fork-simulator was built from")
	fs.IntVar(&f.parallel, "parallel", 4, "the most runs to run at the same time")
	if err := fs.Parse(args); err != nil {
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
		func() error { return f.compareRecords(ctx, starter, stdout) },
		func() error { return f.rankChoices(ctx, starter) },
		func() error { return f.aggregate(ctx, starter) },
	}
	for _, step := range steps {
		if err := step(); err != nil {
			fmt.Fprintf(stderr, "seed: %v\n", err)
			return 1
		}
	}
	return 0
}

func (f *seedFlags) runAll(ctx context.Context, starter processStarter) error {
	var jobs []func(context.Context) error
	for _, s := range seedSchedulers() {
		for _, dir := range []string{f.evaluatorRecordsDir(s), f.originalOutputDir(s)} {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return err
			}
		}
		jobs = append(jobs,
			func(ctx context.Context) error { return f.runEvaluator(ctx, starter, s) },
			func(ctx context.Context) error { return starter.Run(ctx, f.originalCommand(s)) },
		)
	}
	return runJobs(ctx, f.parallel, jobs)
}

func (f *seedFlags) convertOriginals(ctx context.Context, starter processStarter) error {
	for _, s := range seedSchedulers() {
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

func (f *seedFlags) inputArgs(subcommand string) []string {
	return []string{
		subcommand, "--nodes=" + f.input.nodesPath, "--pods=" + f.input.podsPath, "--seed=" + strconv.FormatInt(f.input.params.Seed, 10),
		"--inflation=" + strconv.FormatFloat(f.input.params.Inflation, 'f', -1, 64), "--delta=" + f.input.params.Delta.String(),
	}
}

func (f *seedFlags) convertedRecordsDir(s seedScheduler) string {
	return filepath.Join(f.outDir, "original-records", s.name)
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

type machineProbe struct {
	key  string
	path string
	args []string
}

func (f *seedFlags) describeMachine(ctx context.Context, starter processStarter, now func() time.Time) error {
	probes := []machineProbe{{"uname", "uname", []string{"-a"}}}
	if runtime.GOOS == "darwin" {
		probes = append(probes,
			machineProbe{"cpu", "sysctl", []string{"-n", "machdep.cpu.brand_string"}},
			machineProbe{"memsize", "sysctl", []string{"-n", "hw.memsize"}},
		)
	}
	values := map[string]string{}
	for _, p := range probes {
		out := filepath.Join(f.logDir(), "machine-"+p.key+".txt")
		if err := starter.Run(ctx, command{Path: p.path, Args: p.args, StdoutPath: out}); err != nil {
			return fmt.Errorf("describing the machine with %s: %w", p.path, err)
		}
		text, err := os.ReadFile(out)
		if err != nil {
			return err
		}
		values[p.key] = strings.TrimSpace(string(text))
	}
	var b strings.Builder
	fmt.Fprintf(&b, "captured_at_utc: %s\n", now().UTC().Format(time.RFC3339))
	fmt.Fprintf(&b, "uname: %s\n", values["uname"])
	fmt.Fprintf(&b, "goos: %s\ngoarch: %s\nncpu: %d\n", runtime.GOOS, runtime.GOARCH, runtime.NumCPU())
	for _, key := range []string{"cpu", "memsize"} {
		if value, ok := values[key]; ok {
			fmt.Fprintf(&b, "%s: %s\n", key, value)
		}
	}
	return os.WriteFile(filepath.Join(f.outDir, "machine.txt"), []byte(b.String()), 0o644)
}

func runJobs(ctx context.Context, parallel int, jobs []func(context.Context) error) error {
	slots := make(chan struct{}, parallel)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var failures error
	for _, job := range jobs {
		slots <- struct{}{}
		mu.Lock()
		failed := failures != nil
		mu.Unlock()
		if failed {
			<-slots
			break
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			if err := job(ctx); err != nil {
				mu.Lock()
				failures = errors.Join(failures, err)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return failures
}

func (f *seedFlags) runEvaluator(ctx context.Context, starter processStarter, s seedScheduler) error {
	run := f.evaluatorCommand(s)
	if err := starter.Run(ctx, run); err != nil {
		return err
	}
	if s.scorer == "" {
		return nil
	}
	tieRatesDir := filepath.Join(f.outDir, "tie-rates", "evaluator")
	if err := os.MkdirAll(tieRatesDir, 0o755); err != nil {
		return err
	}
	count := command{Path: filepath.Join(f.binDir, "tierate"), Args: []string{
		"--log=" + run.StderrPath, "--scorer=" + s.scorer, "--output=" + filepath.Join(tieRatesDir, s.profile+".csv"),
	}}
	if err := starter.Run(ctx, count); err != nil {
		return err
	}
	return gzipAndRemove(run.StderrPath)
}

func gzipAndRemove(path string) (err error) {
	in, err := os.Open(path)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(path + ".gz")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, out.Close()) }()
	w, err := gzip.NewWriterLevel(out, gzip.BestSpeed)
	if err != nil {
		return err
	}
	if _, err := io.Copy(w, in); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	return os.Remove(path)
}

func (f *seedFlags) evaluatorCommand(s seedScheduler) command {
	args := append(f.inputArgs("run"), "--schedulers="+s.name, "--out="+f.evaluatorRecordsDir(s))
	if s.scorer != "" {
		args = append(args, "--scheduler-log-verbosity=10")
	}
	return command{
		Path: filepath.Join(f.binDir, "xc"), Args: args,
		StdoutPath: filepath.Join(f.logDir(), "evaluator-"+s.name+".out"),
		StderrPath: filepath.Join(f.logDir(), "evaluator-"+s.name+".stderr"),
	}
}

func (f *seedFlags) logDir() string { return filepath.Join(f.outDir, "log") }

func (f *seedFlags) evaluatorRecordsDir(s seedScheduler) string {
	return filepath.Join(f.outDir, "evaluator", s.name)
}

func (f *seedFlags) originalOutputDir(s seedScheduler) string {
	return filepath.Join(f.outDir, "original", s.name)
}

func (f *seedFlags) originalCommand(s seedScheduler) command {
	executable := f.originalSimulator
	if s.fork {
		executable = f.forkSimulator
	}
	outDir := f.originalOutputDir(s)
	args := []string{"-d", outDir, "-e", "-b", "-f", filepath.Dir(f.input.podsPath)}
	args = append(args, s.policy...)
	if s.randomTieBreak {
		args = append(args, "--tie-break", "random")
	}
	args = append(args,
		"-tune", strconv.FormatFloat(f.input.params.Inflation, 'f', -1, 64),
		"-tuneseed", strconv.FormatInt(f.input.params.Seed, 10),
		"--shuffle-pod=true", "-y", filepath.Join(outDir, "snapshot", "yaml"),
	)
	logPath := filepath.Join(f.logDir(), "original-"+s.name+".out")
	return command{Path: executable, Args: args, StdoutPath: logPath, StderrPath: logPath}
}
