package main

import (
	"bytes"
	"fmt"
	"slices"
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

const manyNodes = 300

func registeredNodes(r *fakeRun) []string {
	var nodes []string
	for _, tr := range r.transitions {
		if tr["operation"] == "register_node" && tr["state"] == "available" {
			nodes = append(nodes, tr["component_id"].(string))
		}
	}
	return nodes
}

func TestRun_FGDPlacesAPodOnTheFirstNodeInNameOrderAmongEqualScores(t *testing.T) {
	r := runFGD(t, identicalNodes("openb-node", manyNodes), podsHeader+gpuPodRow, "--seed=7")

	nodes := registeredNodes(r)
	if len(nodes) != manyNodes {
		t.Fatalf("nodes registered = %d, want %d", len(nodes), manyNodes)
	}
	if got, want := firstAssignedNode(t, r), slices.Min(nodes); got != want {
		t.Errorf("placed on %s, want %s, the first of %d equal nodes in name order", got, want, manyNodes)
	}
}

func TestRun_ADifferentSeedPlacesTheFirstPodOnAnotherOfTheEqualNodes(t *testing.T) {
	placed := map[string]bool{}
	for _, seed := range []string{"1", "2", "3"} {
		node := firstAssignedNode(t, runFGD(t, identicalNodes("openb-node", manyNodes), podsHeader+gpuPodRow, "--seed="+seed))
		_, original, _ := strings.Cut(node, "-")
		placed[original] = true
	}

	if len(placed) < 2 {
		t.Errorf("three seeds placed the pod on the same node of the input %v, want at least 2 nodes", placed)
	}
}

func TestRun_FGDChoosesTheNodeWithTheHighestScoreAmongAllNodes(t *testing.T) {
	last := nodeName("openb-node", manyNodes)
	nodes := nodesHeader
	for i := 0; i < manyNodes; i++ {
		nodes += fmt.Sprintf("%s,1000,262144,8,V100M16\n", nodeName("openb-node", i))
	}
	nodes += last + ",100000,262144,8,V100M16\n"

	got := firstAssignedNode(t, runFGD(t, nodes, podsHeader+gpuPodRow))

	if !strings.HasSuffix(got, "-"+last) {
		t.Errorf("placed on %s, want %s (the only node whose CPU is not used up by the pod)", got, last)
	}
}
