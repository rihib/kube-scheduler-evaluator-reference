//go:build integration

package main

import (
	"bytes"
	"github.com/pfnet/kube-scheduler-evaluator-reference/internal/gitrepo"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// testdata is the repository's testdata directory, resolved before the test changes
// directory.
var testdata = func() string {
	dir, err := filepath.Abs(filepath.Join("..", "..", "testdata"))
	if err != nil {
		panic(err)
	}
	return dir
}()

// openb の形の数行の CSV（リポジトリに置いたもの）を --nodes・--pods で渡すと、
// ネットワークに出ずに最後まで流れる。nvidia.com/gpu で GPU を求める upstream の
// シナリオを、アダプター無しで流せるので、記録のノードの容量とタスクの要求に
// nvidia.com/gpu が整数のまま出る。メトリクスの送り先は渡さない。
func TestRun_RunsGPU2023FromLocalCSVsWithoutAdapter(t *testing.T) {
	gitrepo.Init(t)
	outDir := t.TempDir()

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + filepath.Join(testdata, "openb", "openb_node_list_all_node.csv"),
		"--pods=" + filepath.Join(testdata, "openb", "openb_pod_list_default.csv"),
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
	record, err := os.ReadFile(filepath.Join(outDir, entries[0].Name()))
	if err != nil {
		t.Fatalf("failed to read record: %v", err)
	}
	if !strings.Contains(string(record), `"nvidia.com/gpu"`) {
		t.Errorf("record does not mention nvidia.com/gpu:\n%s", record)
	}
}
