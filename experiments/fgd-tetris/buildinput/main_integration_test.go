//go:build integration

package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// gpu=1: the command filters the node CSV to GPU-having nodes before
// building the input version (spec.md's decision 8), so a node with gpu=0
// would never reach scenario.Build and the pods below (which don't
// request any GPU) would have no node to fit.
const nodesCSV = "sn,cpu_milli,memory_mib,gpu,model\n" +
	"openb-node-0000,1000,1048576,1,V100M16\n"

// creation_time 0, 20, 40 (投入期間100s、100で終わるpod-0003は重なりが無く
// 需要に効かない), 実行時間10sの3Podが実行時間で飽和する（gapが100,80,60と
// 実行時間10sより大きい）ので、cpuのρ(倍率1) = 1000*(10+10+10) /
// (1000*100) = 0.3 になる。
const podsCSV = "name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time\n" +
	"openb-pod-0000,1000,1,0,0,,LS,Running,0,10,0\n" +
	"openb-pod-0001,1000,1,0,0,,LS,Running,20,30,20\n" +
	"openb-pod-0002,1000,1,0,0,,LS,Running,40,50,40\n" +
	"openb-pod-0003,1000,1,0,0,,LS,Running,100,110,100\n"

func writeTempCSV(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("failed to write %s: %v", path, err)
	}
	return path
}

// 本番と同じ形の引数で動かすと、選んだノードの台数と形ごとの台数・使った
// Podの件数・除いたPendingの件数・Failedの件数・倍率・倍率をかける前と後の
// ρが表示される。
func TestRun_PrintsSummary(t *testing.T) {
	nodesPath := writeTempCSV(t, "nodes.csv", nodesCSV)
	podsPath := writeTempCSV(t, "pods.csv", podsCSV)

	var stdout, stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
		"--seed=1",
		"--rho=1.1",
		"--shrink=1.0",
	}, &stdout, &stderr)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	out := stdout.String()
	for _, want := range []string{
		"selected nodes: 1",
		"used pods:       4",
		"excluded pending: 0",
		"failed pods:     0",
		"max=1.100000",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("stdout = %q, want it to contain %q", out, want)
		}
	}
}

// ノードのCSVのパスが存在しないときは、終了コードが0でなく、stderr に
// その旨が出て、stdout には要約が出ない。
func TestRun_FailsWhenNodesPathDoesNotExist(t *testing.T) {
	podsPath := writeTempCSV(t, "pods.csv", podsCSV)

	var stdout, stderr bytes.Buffer
	code := run([]string{
		"--nodes=/no/such/file.csv",
		"--pods=" + podsPath,
	}, &stdout, &stderr)

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if stderr.String() == "" {
		t.Errorf("stderr is empty, want an error message")
	}
	if stdout.String() != "" {
		t.Errorf("stdout = %q, want empty", stdout.String())
	}
}

// Pod のCSVが壊れている（列が足りない）と、scenario.Build がエラーを
// 返し、終了コードが0でなくなる。
func TestRun_FailsWhenPodsCSVIsMalformed(t *testing.T) {
	nodesPath := writeTempCSV(t, "nodes.csv", nodesCSV)
	podsPath := writeTempCSV(t, "pods.csv", "name,cpu_milli\nopenb-pod-0000,1000\n")

	var stdout, stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
	}, &stdout, &stderr)

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if stdout.String() != "" {
		t.Errorf("stdout = %q, want empty", stdout.String())
	}
}
