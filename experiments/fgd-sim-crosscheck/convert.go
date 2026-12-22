package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/pfnet/kube-scheduler-evaluator-reference/experiments/fgd-sim-crosscheck/original"
	"github.com/pfnet/kube-scheduler-evaluator-reference/experiments/fgd-sim-crosscheck/scenario"
	"github.com/pfnet/kube-scheduler-evaluator-reference/runner"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibabanameorder"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibabarandom"
)

const scenarioName = "fgd-sim-crosscheck"

type convertedHeader struct {
	EvaluationID string            `json:"evaluation_id"`
	ScenarioID   string            `json:"scenario_id"`
	Iteration    int               `json:"iteration"`
	Input        convertedInput    `json:"input"`
	Execution    convertedExec     `json:"execution"`
	Scheduler    convertedSchedule `json:"scheduler"`
}

type convertedInput struct {
	ID     string            `json:"id"`
	Seed   string            `json:"seed"`
	Params map[string]string `json:"params"`
}

type convertedExec struct {
	EvaluatorVersion string `json:"evaluator_version"`
	CallerCommit     string `json:"caller_commit"`
	Hardware         string `json:"hardware"`
}

type convertedSchedule struct {
	Kind    string `json:"kind"`
	Profile string `json:"profile"`
}

var convertibleProfiles = map[string]string{
	"fgd":                 "FGD",
	alibabanameorder.Name: alibabanameorder.Profile,
	fgdRandomTieBreakName: fgdRandomTieBreakProfile,
	alibabarandom.Name:    alibabarandom.Profile,
}

func runConvert(args []string, stderr io.Writer, referenceCommitProvider func() (string, error)) int {
	fs := flag.NewFlagSet("fgd-sim-crosscheck convert", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var input inputFlags
	input.register(fs)
	scheduler := fs.String("scheduler", "fgd", "scheduler the original simulator was run with (fgd, alibaba-name-order, fgd-random-tie-break or alibaba-random)")
	logPath := fs.String("log", "", "log the original simulator wrote")
	snapshotPath := fs.String("snapshot", "", "pod-snapshot.yaml the original simulator wrote with -y")
	originalCommit := fs.String("original-commit", "", "commit of the original simulator that was run")
	outDir := fs.String("out", "records", "directory the converted record is written to")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	profile, ok := convertibleProfiles[*scheduler]
	if !ok {
		fmt.Fprintf(stderr, "convert: unknown scheduler %q (known: fgd, alibaba-name-order, fgd-random-tie-break, alibaba-random)\n", *scheduler)
		return 2
	}
	for name, value := range map[string]string{"--log": *logPath, "--snapshot": *snapshotPath, "--original-commit": *originalCommit} {
		if strings.TrimSpace(value) == "" {
			fmt.Fprintf(stderr, "convert: %s is required\n", name)
			return 2
		}
	}
	if !input.validate("convert", stderr) {
		return 2
	}
	inputID, ok := input.inputID("convert", stderr)
	if !ok {
		return 2
	}
	nodesYAML, podsYAML, err := input.readFiles()
	if err != nil {
		fmt.Fprintf(stderr, "convert: %v\n", err)
		return 1
	}
	events, err := scenario.Build(bytes.NewReader(nodesYAML), bytes.NewReader(podsYAML), input.params)
	if err != nil {
		fmt.Fprintf(stderr, "convert: %v\n", err)
		return 1
	}
	logFile, err := os.Open(*logPath)
	if err != nil {
		fmt.Fprintf(stderr, "convert: %v\n", err)
		return 1
	}
	defer logFile.Close()
	snapshotFile, err := os.Open(*snapshotPath)
	if err != nil {
		fmt.Fprintf(stderr, "convert: %v\n", err)
		return 1
	}
	defer snapshotFile.Close()
	lines, err := original.Convert(events, logFile, snapshotFile)
	if err != nil {
		fmt.Fprintf(stderr, "convert: %v\n", err)
		return 1
	}
	if referenceCommitProvider == nil {
		referenceCommitProvider = runner.ReferenceCommit
	}
	commit, err := referenceCommitProvider()
	if err != nil {
		fmt.Fprintf(stderr, "convert: failed to read the reference commit: %v\n", err)
		return 1
	}

	identity := scenario.Identity(inputID, input.params, scenario.EnvironmentOriginalSimulator)
	identity.Params["original_simulator_commit"] = *originalCommit
	header := convertedHeader{
		EvaluationID: "evaluation-original-simulator-" + shorten(*originalCommit),
		ScenarioID:   "scenario-" + scenarioName + "-" + *scheduler,
		Input:        convertedInput{ID: identity.InputID, Seed: identity.Seed, Params: identity.Params},
		Execution:    convertedExec{EvaluatorVersion: "original-simulator", CallerCommit: commit, Hardware: "not recorded"},
		Scheduler:    convertedSchedule{Kind: "kube-scheduler", Profile: profile},
	}
	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		fmt.Fprintf(stderr, "convert: %v\n", err)
		return 1
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	if err := enc.Encode(header); err != nil {
		fmt.Fprintf(stderr, "convert: %v\n", err)
		return 1
	}
	for _, line := range lines {
		if err := enc.Encode(line); err != nil {
			fmt.Fprintf(stderr, "convert: %v\n", err)
			return 1
		}
	}
	path := filepath.Join(*outDir, "original-simulator-"+*scheduler+".jsonl")
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		fmt.Fprintf(stderr, "convert: %v\n", err)
		return 1
	}
	return 0
}

func shorten(commit string) string {
	if len(commit) > 12 {
		return commit[:12]
	}
	return commit
}
