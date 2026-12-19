package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"path/filepath"
	"strconv"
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

func runSeed(args []string, stdout, stderr io.Writer, starter processStarter) int {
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

	for _, s := range seedSchedulers() {
		runArgs := []string{
			"run", "--nodes=" + f.input.nodesPath, "--pods=" + f.input.podsPath, "--seed=" + strconv.FormatInt(f.input.params.Seed, 10),
			"--schedulers=" + s.name, "--out=" + filepath.Join(f.outDir, "evaluator", s.name),
		}
		if s.scorer != "" {
			runArgs = append(runArgs, "--scheduler-log-verbosity=10")
		}
		if err := starter.Run(context.Background(), command{Path: filepath.Join(f.binDir, "xc"), Args: runArgs}); err != nil {
			fmt.Fprintf(stderr, "seed: %v\n", err)
			return 1
		}
		if err := starter.Run(context.Background(), f.originalCommand(s)); err != nil {
			fmt.Fprintf(stderr, "seed: %v\n", err)
			return 1
		}
	}
	return 0
}

func (f *seedFlags) originalCommand(s seedScheduler) command {
	executable := f.originalSimulator
	if s.fork {
		executable = f.forkSimulator
	}
	outDir := filepath.Join(f.outDir, "original", s.name)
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
	return command{Path: executable, Args: args}
}
