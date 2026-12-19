package main

import (
	"path/filepath"
	"strconv"
)

func (f *seedFlags) inputArgs(subcommand string) []string {
	return []string{
		subcommand, "--nodes=" + f.input.nodesPath, "--pods=" + f.input.podsPath, "--seed=" + strconv.FormatInt(f.input.params.Seed, 10),
		"--inflation=" + strconv.FormatFloat(f.input.params.Inflation, 'f', -1, 64), "--delta=" + f.input.params.Delta.String(),
	}
}

func (f *seedFlags) convertedRecordsDir(s seedScheduler) string {
	return filepath.Join(f.outDir, "original-records", s.name)
}

func (f *seedFlags) evaluatorCommand(s seedScheduler) command {
	args := append(f.inputArgs("run"), "--schedulers="+s.name, "--out="+f.evaluatorRecordsDir(s))
	if s.logsScores() {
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
