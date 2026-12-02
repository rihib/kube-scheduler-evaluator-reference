package main

import (
	"os"
	"strings"
	"testing"
)

func smokeParagraphOfReadme(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile("../../README.md")
	if err != nil {
		t.Fatalf("read README: %v", err)
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.Contains(line, "`experiments/smoke`") {
			return line
		}
	}
	t.Fatal("README has no paragraph for experiments/smoke")
	return ""
}

func TestReadme_NamesEveryScenarioSmokeRuns(t *testing.T) {
	paragraph := smokeParagraphOfReadme(t)
	for _, n := range scenarioNames() {
		if !strings.Contains(paragraph, "`"+n+"`") {
			t.Errorf("README smoke paragraph does not name the scenario %q", n)
		}
	}
}

func TestReadme_NamesTheSchedulersTheConstraintScenarioRunsWith(t *testing.T) {
	paragraph := smokeParagraphOfReadme(t)
	for n := range schedulersOfThisExperiment() {
		if !strings.Contains(paragraph, "`"+n+"`") {
			t.Errorf("README smoke paragraph does not name the scheduler %q", n)
		}
	}
}
