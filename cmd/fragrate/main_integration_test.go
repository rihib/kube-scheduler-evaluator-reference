//go:build integration

package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const fragrateNodesCSV = "sn,cpu_milli,memory_mib,gpu,model\n" +
	"openb-node-0000,1000,1048576,1,V100M16\n"

// cpu_milli=0, gpu_milli=500, num_gpu=1: 1つめのPodが、series_test.goのrequests
// と同じGPU要求(半分)を持つ。2つめはCPUだけのPod（series_test.goの記録には
// 出てこない）で、ρの計算に投入期間の幅を持たせるためだけに置く
// (gpuRequestsFromEventsの順でrequests[0]が1つめのPodのRequestになる)。
const fragrateOnePodCSV = "name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time\n" +
	"openb-pod-0000,0,1,1,500,,LS,Running,0,10,0\n" +
	"openb-pod-0001,1000,1,0,0,,LS,Running,10,20,10\n"

func writeTempFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("failed to write %s: %v", path, err)
	}
	return path
}

// 本番と同じ形の引数（入力の版を作るCSVと、記録のパス）で動かすと、断片化率の
// 時系列がCSVとして--outputに書き出される。series_test.goのTestBuildFragmentation
// Series_...と同じ記録・同じ1Podの入力を使うので、行の値も同じになる。
func TestRun_WritesFragmentationSeriesCSV(t *testing.T) {
	nodesPath := writeTempFile(t, "nodes.csv", fragrateNodesCSV)
	podsPath := writeTempFile(t, "pods.csv", fragrateOnePodCSV)
	recordPath := writeTempFile(t, "record.jsonl", recordText)
	outputPath := filepath.Join(t.TempDir(), "out", "fragmentation.csv")

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
		"--seed=1",
		"--rho=0.5",
		"--shrink=1.0",
		"--record=" + recordPath,
		"--output=" + outputPath,
	}, &stderr)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	content, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("failed to read %s: %v", outputPath, err)
	}
	lines := strings.Split(strings.TrimRight(string(content), "\n"), "\n")
	if len(lines) != 3 { // header + 2 time points
		t.Fatalf("output has %d line(s), want 3:\n%s", len(lines), content)
	}
	if lines[0] != "time,fragmentation_amount_milli,gpu_free_milli,pending_gpu_request_milli" {
		t.Errorf("header = %q", lines[0])
	}
	// 2つめのCPUだけのPod（series_test.goには無い）が分布にもう1クラス加わる
	// (重みはどちらも0.5): GPU共有のクラスは空きで満たせる(0を加える)が、
	// CPUだけのクラスはGPUに一切アクセスできないため、ノードの空きGPU全体が
	// 無駄になる(fragTypeOf: GPUCount==0はfragWasted)。
	// t=0: 空き1000 x 重み0.5 = 500。t=10: 500分bindされた後、空き500 x 0.5 = 250。
	if !strings.HasSuffix(lines[1], ",500,1000,500") {
		t.Errorf("row 1 = %q, want it to end with ,500,1000,500", lines[1])
	}
	if !strings.HasSuffix(lines[2], ",250,500,0") {
		t.Errorf("row 2 = %q, want it to end with ,250,500,0", lines[2])
	}
}

// --record のパスが存在しないと、終了コードが0でなく、stderr にその旨が出る。
func TestRun_FailsWhenRecordPathDoesNotExist(t *testing.T) {
	nodesPath := writeTempFile(t, "nodes.csv", fragrateNodesCSV)
	podsPath := writeTempFile(t, "pods.csv", fragrateOnePodCSV)

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
		"--record=/no/such/record.jsonl",
		"--output=" + filepath.Join(t.TempDir(), "out.csv"),
	}, &stderr)

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if stderr.String() == "" {
		t.Errorf("stderr is empty, want an error message")
	}
}
