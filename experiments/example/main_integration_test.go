//go:build integration

package main

import (
	"bytes"
	"github.com/pfnet/kube-scheduler-evaluator-reference/internal/gitrepo"
	"github.com/pfnet/kube-scheduler-evaluator-reference/internal/recordheader"
	"os"
	"path/filepath"
	"testing"
)

// 記録の置き場所だけを渡し、メトリクスの送り先を渡さずに、最後まで流れて記録が
// できる。
func TestRun_RunsExampleWithoutMetricsDestination(t *testing.T) {
	gitrepo.Init(t)
	outDir := t.TempDir()

	var stderr bytes.Buffer
	code := run([]string{
		"--iterations=1",
		"--out=" + outDir,
	}, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}

	entries, err := os.ReadDir(outDir)
	if err != nil {
		t.Fatalf("failed to read output dir: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("record file count = %d, want 1: %v", len(entries), entries)
	}
}

func TestRun_WritesScenarioNameAsInputIDInRecordHeader(t *testing.T) {
	gitrepo.Init(t)
	outDir := t.TempDir()

	var stderr bytes.Buffer
	code := run([]string{
		"--iterations=1",
		"--out=" + outDir,
	}, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}

	entries, err := os.ReadDir(outDir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("record files = %v (err: %v), want 1", entries, err)
	}
	header := recordheader.Read(t, filepath.Join(outDir, entries[0].Name()))
	if header.Input.ID != "example" {
		t.Errorf("input.id = %q, want %q", header.Input.ID, "example")
	}
}
