//go:build integration

package main

import (
	"bytes"
	"encoding/json"
	"github.com/pfnet/kube-scheduler-evaluator-reference/internal/gitrepo"
	"github.com/pfnet/kube-scheduler-evaluator-reference/internal/recordheader"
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
// シナリオを、アダプター無しで流せるので、記録のノードの容量、GPU を求める Pod の
// 要求と割当に nvidia.com/gpu が整数のまま出て、GPU の要らない Pod の要求と GPU の
// 無いノードの容量には出ない。メトリクスの送り先は渡さない。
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
	data, err := os.ReadFile(filepath.Join(outDir, entries[0].Name()))
	if err != nil {
		t.Fatalf("failed to read record: %v", err)
	}

	capacityGPU := map[string]any{} // node name -> nvidia.com/gpu in its capacity (absent: no entry)
	var requests []map[string]any   // each created task's resource_request
	var allocatedGPU []any          // nvidia.com/gpu of each allocation
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n")[1:] {
		var l struct {
			Operation     string `json:"operation"`
			ComponentID   string `json:"component_id"`
			State         string `json:"state"`
			After         any    `json:"after"`
			TaskImmutable struct {
				ResourceRequest map[string]any `json:"resource_request"`
			} `json:"task_immutable"`
		}
		if err := json.Unmarshal([]byte(line), &l); err != nil {
			t.Fatalf("record line is not valid JSON: %v (line: %s)", err, line)
		}
		switch {
		case l.Operation == "register_node" && l.State == "resource_capacity":
			capacityGPU[l.ComponentID] = asMap(l.After)["nvidia.com/gpu"]
		case l.Operation == "create_task" && l.State == "instance_status":
			requests = append(requests, l.TaskImmutable.ResourceRequest)
		case l.Operation == "assign_node" && l.State == "allocated_resource":
			allocatedGPU = append(allocatedGPU, asMap(l.After)["nvidia.com/gpu"])
		}
	}

	if capacityGPU["openb-node-0000"] != "8" || capacityGPU["openb-node-0001"] != "2" {
		t.Errorf("GPU capacity of the GPU nodes = %v, %v, want \"8\" and \"2\"", capacityGPU["openb-node-0000"], capacityGPU["openb-node-0001"])
	}
	if v, ok := capacityGPU["openb-node-0002"]; !ok || v != nil {
		t.Errorf("GPU capacity of the node without GPUs = %v (registered: %v), want none", v, ok)
	}
	var gpuRequests, cpuOnlyRequests int
	for _, r := range requests {
		switch r["nvidia.com/gpu"] {
		case "1":
			gpuRequests++
		case nil:
			cpuOnlyRequests++
		}
	}
	if len(requests) != 3 || gpuRequests != 2 || cpuOnlyRequests != 1 {
		t.Errorf("task requests = %v, want 3 tasks: two asking for nvidia.com/gpu \"1\" and one asking for none", requests)
	}
	var gpuAllocations int
	for _, v := range allocatedGPU {
		if v == "1" {
			gpuAllocations++
		}
	}
	if gpuAllocations != 2 {
		t.Errorf("allocations with nvidia.com/gpu \"1\" = %d, want 2", gpuAllocations)
	}
}

// asMap returns v as a JSON object, or nil if it is not one.
func asMap(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

// CSV のパスが存在しなければ、どちらの一覧かを示して終了コードが 0 でなくなり、
// 記録のファイルは 1 つもできない。
func TestRun_FailsWhenACSVPathDoesNotExist(t *testing.T) {
	gitrepo.Init(t)
	nodes := filepath.Join(testdata, "openb", "openb_node_list_all_node.csv")
	pods := filepath.Join(testdata, "openb", "openb_pod_list_default.csv")
	for _, tc := range []struct{ name, nodes, pods, want string }{
		{"nodes", "/no/such/file.csv", pods, "node list"},
		{"pods", nodes, "/no/such/file.csv", "pod list"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			outDir := t.TempDir()
			var stderr bytes.Buffer

			code := run([]string{"--nodes=" + tc.nodes, "--pods=" + tc.pods, "--out=" + outDir}, &stderr)

			if code == 0 {
				t.Fatalf("exit code = 0, want nonzero")
			}
			if !strings.Contains(stderr.String(), tc.want) {
				t.Errorf("stderr = %q, want it to say which list failed (%q)", stderr.String(), tc.want)
			}
			if entries, err := os.ReadDir(outDir); err == nil && len(entries) != 0 {
				t.Errorf("record files = %v, want none", entries)
			}
		})
	}
}

func TestRun_WritesPodListNameAsInputIDInRecordHeader(t *testing.T) {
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
	if err != nil || len(entries) != 1 {
		t.Fatalf("record files = %v (err: %v), want 1", entries, err)
	}
	header := recordheader.Read(t, filepath.Join(outDir, entries[0].Name()))
	if header.Input.ID != "openb_pod_list_default" {
		t.Errorf("input.id = %q, want %q", header.Input.ID, "openb_pod_list_default")
	}
}
