package main

import (
	"bytes"
	"os"
	"strings"
	"testing"
)

func TestRun_ExternalFlagRefusesASchedulerExternalModeCannotRunBeforeRunningAnything(t *testing.T) {
	outDir := t.TempDir()

	var stderr bytes.Buffer
	code := run([]string{"--external", "--schedulers=tetris", "--out=" + outDir}, &stderr)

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
