package main

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"testing"
)

const nodesHeader = "sn,cpu_milli,memory_mib,gpu,model\n"

const podsHeader = "name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time\n"

const gpuPodRow = "openb-pod-0000,1000,1024,1,500,,LS,Running,0,1000,0\n"

const tinyInflation = "--inflation=0.001"

func nodeName(prefix string, i int) string { return fmt.Sprintf("%s-%03d", prefix, i) }

func identicalNodes(prefix string, count int) string {
	var b strings.Builder
	b.WriteString(nodesHeader)
	for i := 0; i < count; i++ {
		fmt.Fprintf(&b, "%s,32000,262144,8,V100M16\n", nodeName(prefix, i))
	}
	return b.String()
}

func assignedNodes(r *fakeRun) []string {
	var nodes []string
	for _, tr := range r.transitions {
		if tr["operation"] == "assign_node" && tr["state"] == "assigned_node" {
			nodes = append(nodes, tr["after"].(string))
		}
	}
	return nodes
}

func nodeOfThePodWithoutAGPU(t *testing.T, r *fakeRun) string {
	t.Helper()
	for _, tr := range r.transitions {
		if tr["operation"] != "assign_node" || tr["state"] != "allocated_resource" {
			continue
		}
		if allocated, ok := tr["after"].(map[string]any); ok {
			if _, hasGPU := allocated["gpu#0"]; !hasGPU {
				return tr["component_id"].(string)
			}
		}
	}
	t.Fatalf("no pod without a GPU was assigned to a node")
	return ""
}

func runFGD(t *testing.T, nodesCSV, podsCSV string, flags ...string) *fakeRun {
	t.Helper()
	store := &fakeRecordStore{}
	var stderr bytes.Buffer
	args := append([]string{
		"--nodes=" + writeTempCSV(t, "nodes.csv", nodesCSV),
		"--pods=" + writeTempCSV(t, runTestPodsFile, podsCSV),
		"--schedulers=fgd",
		tinyInflation,
	}, flags...)
	if code := run(args, &stderr, store.factory, fakeCommit); code != 0 || len(store.runs) != 1 {
		t.Fatalf("flags %v: exit code = %d, runs = %d, want 0 and 1 (stderr: %s)", flags, code, len(store.runs), stderr.String())
	}
	return store.runs[0]
}

func firstAssignedNode(t *testing.T, r *fakeRun) string {
	t.Helper()
	nodes := assignedNodes(r)
	if len(nodes) == 0 {
		t.Fatalf("no pod was assigned to a node")
	}
	return nodes[0]
}

func indexOf(t *testing.T, prefix, node string) int {
	t.Helper()
	i, err := strconv.Atoi(strings.TrimPrefix(node, prefix+"-"))
	if err != nil {
		t.Fatalf("node %q is not named %s-<index>", node, prefix)
	}
	return i
}

const tieBreakFlags = "--fgd-original=tie-break,all-nodes"

func TestRun_TieBreakMatchedToOriginal_SameSeedPlacesTheFirstPodOnTheSameNodeEveryTime(t *testing.T) {
	nodes := identicalNodes("openb-node", 130)

	first := firstAssignedNode(t, runFGD(t, nodes, podsHeader+gpuPodRow, tieBreakFlags, "--seed=7"))
	for i := 0; i < 2; i++ {
		again := firstAssignedNode(t, runFGD(t, nodes, podsHeader+gpuPodRow, tieBreakFlags, "--seed=7"))
		if again != first {
			t.Errorf("run %d placed the pod on %s, want %s as in the first run", i+2, again, first)
		}
	}
}

func TestRun_TieBreakMatchedToOriginal_ADifferentSeedCanPlaceTheFirstPodOnAnotherNode(t *testing.T) {
	nodes := identicalNodes("openb-node", 130)

	placed := map[string]bool{}
	for _, seed := range []string{"1", "2", "3", "4", "5"} {
		placed[firstAssignedNode(t, runFGD(t, nodes, podsHeader+gpuPodRow, tieBreakFlags, "--seed="+seed))] = true
	}

	if len(placed) < 2 {
		t.Errorf("five seeds placed the pod on %d node(s) %v, want at least 2", len(placed), placed)
	}
}

func TestRun_TieBreakMatchedToOriginal_RenamingTheNodesKeepsThePositionTheFirstPodIsPlacedAt(t *testing.T) {
	original := identicalNodes("openb-node", 130)
	var reversed strings.Builder
	reversed.WriteString(nodesHeader)
	for i := 0; i < 130; i++ {
		fmt.Fprintf(&reversed, "renamed-%03d,32000,262144,8,V100M16\n", 129-i)
	}
	renamedInReverse := reversed.String()

	before := indexOf(t, "openb-node", firstAssignedNode(t, runFGD(t, original, podsHeader+gpuPodRow, tieBreakFlags, "--seed=7")))
	after := 129 - indexOf(t, "renamed", firstAssignedNode(t, runFGD(t, renamedInReverse, podsHeader+gpuPodRow, tieBreakFlags, "--seed=7")))

	if after != before {
		t.Errorf("after renaming the pod is placed at position %d, want position %d as before", after, before)
	}
}

func TestRun_TieBreakMatchedToOriginal_TheNodeWithTheHighestFGDScoreWinsWhateverItsRank(t *testing.T) {
	const special = 64
	var b strings.Builder
	b.WriteString(nodesHeader)
	for i := 0; i < 130; i++ {
		cpu := 1000
		if i == special {
			cpu = 100000
		}
		fmt.Fprintf(&b, "%s,%d,262144,8,V100M16\n", nodeName("openb-node", i), cpu)
	}

	for _, seed := range []string{"1", "2", "3", "4", "5"} {
		got := firstAssignedNode(t, runFGD(t, b.String(), podsHeader+gpuPodRow, tieBreakFlags, "--seed="+seed))
		if want := nodeName("openb-node", special); got != want {
			t.Errorf("seed %s: placed on %s, want %s (the only node whose CPU is not used up by the pod)", seed, got, want)
		}
	}
}

func TestRun_WithoutFGDOriginalFlagsAPodGoesToTheNodeWithTheHigherFGDScore(t *testing.T) {
	nodes := nodesHeader +
		"openb-node-0000,1000,262144,8,V100M16\n" +
		"openb-node-0001,100000,262144,8,V100M16\n"

	got := firstAssignedNode(t, runFGD(t, nodes, podsHeader+gpuPodRow))

	if want := "openb-node-0001"; got != want {
		t.Errorf("placed on %s, want %s (placing on node 0 uses up its CPU, which node 1 does not)", got, want)
	}
}

const cpuOnlySeed = "--seed=1"

func TestRun_CPUOnlyScoreMatchedToOriginal_ACPUOnlyPodGoesToTheNodeWhereItFragmentsLess(t *testing.T) {
	nodes := nodesHeader +
		"openb-node-0000,4000,262144,1,V100M16\n" +
		"openb-node-0001,100000,262144,1,V100M16\n"
	pods := podsHeader +
		"openb-pod-0000,3000,1024,1,500,,LS,Running,0,1000,0\n" +
		"openb-pod-0001,3000,1024,0,0,,LS,Running,0,1000,0\n"

	for i := 0; i < 10; i++ {
		got := nodeOfThePodWithoutAGPU(t, runFGD(t, nodes, pods, "--fgd-original=cpu-only-score", cpuOnlySeed))
		if want := "openb-node-0001"; got != want {
			t.Fatalf("run %d: the CPU-only pod was placed on %s, want %s (on node 0 its 3000 CPU would leave too little CPU for the GPU pod's request, which node 1 does not)", i+1, got, want)
		}
	}
}

func TestRun_AllPointsMatchedToOriginal_ACPUOnlyPodStillGoesToTheNodeWhereItFragmentsLess(t *testing.T) {
	nodes := nodesHeader +
		"openb-node-0000,4000,262144,1,V100M16\n" +
		"openb-node-0001,100000,262144,1,V100M16\n"
	pods := podsHeader +
		"openb-pod-0000,3000,1024,1,500,,LS,Running,0,1000,0\n" +
		"openb-pod-0001,3000,1024,0,0,,LS,Running,0,1000,0\n"

	for i := 0; i < 3; i++ {
		got := nodeOfThePodWithoutAGPU(t, runFGD(t, nodes, pods, "--fgd-original=all", cpuOnlySeed))
		if want := "openb-node-0001"; got != want {
			t.Fatalf("run %d: the CPU-only pod was placed on %s, want %s", i+1, got, want)
		}
	}
}

func TestRun_RefusesWithoutRunningWhenAnOriginalNameIsUnknown(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer

	code := run([]string{
		"--nodes=" + writeTempCSV(t, "nodes.csv", runTestNodesCSV),
		"--pods=" + writeTempCSV(t, runTestPodsFile, runTestPodsCSV),
		"--fgd-original=tie-break,no-such-point",
	}, &stderr, store.factory, fakeCommit)

	if code != 2 || len(store.runs) != 0 {
		t.Errorf("exit code = %d, runs = %d, want 2 and no run (stderr: %s)", code, len(store.runs), stderr.String())
	}
	if !strings.Contains(stderr.String(), "no-such-point") {
		t.Errorf("stderr = %q, want it to name no-such-point", stderr.String())
	}
}

func TestRun_ScenarioIDNamesTheMatchedPoints(t *testing.T) {
	cases := []struct {
		flag string
		want string
	}{
		{"", "scenario-fgd-tetris-inflation-1p3-fgd"},
		{"--fgd-original=tie-break", "scenario-fgd-tetris-inflation-1p3-orig-tie-break-fgd"},
		{"--fgd-original=cpu-only-score", "scenario-fgd-tetris-inflation-1p3-orig-cpu-only-score-fgd"},
		{"--fgd-original=all-nodes", "scenario-fgd-tetris-inflation-1p3-orig-all-nodes-fgd"},
		{"--fgd-original=all", "scenario-fgd-tetris-inflation-1p3-orig-tie-break-cpu-only-score-all-nodes-fgd"},
		{"--fgd-original=all-nodes,tie-break,cpu-only-score", "scenario-fgd-tetris-inflation-1p3-orig-tie-break-cpu-only-score-all-nodes-fgd"},
	}
	for _, tc := range cases {
		t.Run(tc.want, func(t *testing.T) {
			var flags []string
			if tc.flag != "" {
				flags = append(flags, tc.flag)
			}
			store := &fakeRecordStore{}
			var stderr bytes.Buffer
			args := append([]string{
				"--nodes=" + writeTempCSV(t, "nodes.csv", runTestNodesCSV),
				"--pods=" + writeTempCSV(t, runTestPodsFile, runTestPodsCSV),
				"--schedulers=fgd",
			}, flags...)

			code := run(args, &stderr, store.factory, fakeCommit)

			if code != 0 || len(store.runs) != 1 {
				t.Fatalf("exit code = %d, runs = %d, want 0 and 1 (stderr: %s)", code, len(store.runs), stderr.String())
			}
			if got := store.runs[0].scenarioID; got != tc.want {
				t.Errorf("scenarioID = %q, want %q", got, tc.want)
			}
		})
	}
}
