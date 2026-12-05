package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRun_ExternalFlagRefusesASchedulerExternalModeCannotRunBeforeRunningAnything(t *testing.T) {
	outDir := t.TempDir()

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + filepath.Join("..", "..", "testdata", "openb", "openb_node_list_all_node.csv"),
		"--pods=" + filepath.Join("..", "..", "testdata", "openb", "openb_pod_list_default.csv"),
		"--external", "--schedulers=tetris", "--out=" + outDir,
	}, &stderr)

	if code == 0 {
		t.Errorf("exit code = 0, want nonzero")
	}
	if !strings.Contains(stderr.String(), "tetris") {
		t.Errorf("stderr = %q, want it to name tetris", stderr.String())
	}
	if entries, _ := os.ReadDir(outDir); len(entries) != 0 {
		t.Errorf("records written = %d, want 0", len(entries))
	}
}
