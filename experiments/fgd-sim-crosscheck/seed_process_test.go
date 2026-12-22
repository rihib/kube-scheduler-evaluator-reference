package main

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

func TestExecStarter_KeepsWhatAFailedProcessWroteToItsStandardErrorInTheErrorWhenNoFileIsGiven(t *testing.T) {
	err := execStarter{}.Run(context.Background(), command{Path: "sh", Args: []string{"-c", "echo abc | tr a-c x-z >&2; exit 3"}})

	if err == nil {
		t.Fatal("Run succeeded, want the failure of the process")
	}
	if !strings.Contains(err.Error(), "xyz") {
		t.Errorf("error = %q, want it to carry the standard error of the process", err)
	}
}

func TestExecStarter_NamesTheFileTheOutputWasWrittenToInTheErrorOfAFailedProcess(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "run.out")

	err := execStarter{}.Run(context.Background(), command{Path: "sh", Args: []string{"-c", "echo boom; exit 1"}, StdoutPath: logPath, StderrPath: logPath})

	if err == nil || !strings.Contains(err.Error(), logPath) {
		t.Errorf("error = %v, want it to name %s", err, logPath)
	}
}
