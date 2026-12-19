package main

import (
	"bytes"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

func identicalGPUNodes(count int) string { return identicalNodesWithGPUs(count, 1) }

func identicalNodesWithGPUs(count, gpus int) string {
	var nodes strings.Builder
	for i := 0; i < count; i++ {
		nodes.WriteString(fmt.Sprintf("apiVersion: v1\nkind: Node\nmetadata:\n  name: n%03d\nstatus:\n  capacity:\n    alibabacloud.com/gpu-count: '%d'\n    cpu: 64000m\n    memory: 65536Mi\n    pods: '110'\n---\n", i, gpus))
	}
	return nodes.String()
}

func wholeGPUPods(count int) string { return gpuPods(count, 1000) }

func gpuPods(count, milli int) string {
	var pods []string
	for i := 0; i < count; i++ {
		pods = append(pods, fmt.Sprintf("apiVersion: v1\nkind: Pod\nmetadata:\n  name: gpu%02d\n  annotations:\n    alibabacloud.com/gpu-count: '1'\n    alibabacloud.com/gpu-milli: '%d'\nspec:\n  containers:\n  - name: main\n    resources:\n      requests:\n        cpu: 1000m\n        memory: 1024Mi\n", i, milli))
	}
	return strings.Join(pods, "---\n")
}

func runScheduler(t *testing.T, scheduler, nodesYAML, podsYAML, seed, inflation string) *fakeRun {
	t.Helper()
	store := &fakeRecordStore{}
	var stdout, stderr bytes.Buffer

	code := run([]string{
		"run", "--nodes=" + writeFile(t, "openb_nodes.yaml", nodesYAML), "--pods=" + writeFile(t, "openb_pods.yaml", podsYAML),
		"--seed=" + seed, "--inflation=" + inflation, "--schedulers=" + scheduler,
	}, &stdout, &stderr, store.factory, fakeCommit, nil, nil)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	return store.runs[0]
}

func placements(run *fakeRun) []string {
	var nodes []string
	for _, tr := range run.transitions {
		if tr["operation"] == "assign_node" && tr["state"] == "assigned_node" {
			nodes = append(nodes, tr["after"].(string))
		}
	}
	return nodes
}

func smallestNodeName(run *fakeRun) string {
	smallest := ""
	for _, tr := range run.transitions {
		if tr["operation"] == "register_node" && tr["state"] == "node_information" {
			if name := tr["component_id"].(string); smallest == "" || name < smallest {
				smallest = name
			}
		}
	}
	return smallest
}

func TestRun_FGDRandomTieBreakPlacesTheFirstPodOnANodeOtherThanTheSmallestNameAmongEqualScores(t *testing.T) {
	run := runScheduler(t, "fgd-random-tie-break", identicalGPUNodes(250), wholeGPUPods(1), "5", "0.02")

	got := placements(run)

	if len(got) == 0 {
		t.Fatalf("no pod was placed")
	}
	if smallest := smallestNodeName(run); got[0] == smallest {
		t.Errorf("the first pod was placed on %q, the node with the smallest name, want a node drawn at random among the 250 nodes that score alike", smallest)
	}
}

func TestRun_FGDRandomTieBreakWritesARecordWhoseHeaderTellsItFromFGD(t *testing.T) {
	random := runScheduler(t, "fgd-random-tie-break", identicalGPUNodes(2), wholeGPUPods(1), "5", "0.5")
	plain := runScheduler(t, "fgd", identicalGPUNodes(2), wholeGPUPods(1), "5", "0.5")

	got, plainProfile := nested(random.header, "scheduler", "profile"), nested(plain.header, "scheduler", "profile")

	if got != "FGDRandomTieBreak" {
		t.Errorf("scheduler profile = %v, want FGDRandomTieBreak", got)
	}
	if plainProfile != "FGD" {
		t.Errorf("FGD's scheduler profile = %v, want FGD", plainProfile)
	}
}

func TestRun_FGDRandomTieBreakPlacesEveryPodOnTheSameNodesForTheSameSeedAndOnOtherNodesForAnotherSeed(t *testing.T) {
	place := func(seed string) []string {
		return placements(runScheduler(t, "fgd-random-tie-break", identicalGPUNodes(250), wholeGPUPods(1), seed, "0.08"))
	}

	first, again, other := place("5"), place("5"), place("6")

	if len(first) != 20 {
		t.Fatalf("placements = %d, want 20 (the 8%% of 250 GPUs the pods add up to, each asking one)", len(first))
	}
	if !reflect.DeepEqual(first, again) {
		t.Errorf("placements for the same seed differ: %v, then %v", first, again)
	}
	if reflect.DeepEqual(first, other) {
		t.Errorf("placements for seeds 5 and 6 are the same: %v", first)
	}
}

func TestRun_RandomPlacesEachPodOnANodeDrawnAnewSoThatThePodsSpreadOverManyNodes(t *testing.T) {
	run := runScheduler(t, "alibaba-random", identicalGPUNodes(250), gpuPods(1, 100), "5", "0.008")

	got := placements(run)

	distinct := map[string]bool{}
	for _, node := range got {
		distinct[node] = true
	}
	if len(got) != 20 {
		t.Fatalf("placements = %d, want 20 (the 0.8%% of 250 GPUs the pods add up to, each asking 100 milli)", len(got))
	}
	if len(distinct) < 10 {
		t.Errorf("the 20 pods were placed on %d different nodes, want at least 10 of the 250 (one fixed order of nodes for every pod would put them all on one node)", len(distinct))
	}
}

func TestRun_RandomPutsSharedGPUPodsOnDifferentGPUsOfTheNode(t *testing.T) {
	pods := []gpuPod{{"a", 1, 100}, {"b", 1, 100}, {"c", 1, 100}, {"d", 1, 100}}
	allocations := allocationsOnOneNode(t, "alibaba-random", 8, pods, "1", "0.05")

	used := map[string]bool{}
	for _, allocation := range allocations {
		for key := range allocation.(map[string]any) {
			if strings.HasPrefix(key, "gpu#") {
				used[key] = true
			}
		}
	}
	if len(allocations) != 4 {
		t.Fatalf("allocations = %v, want 4", allocations)
	}
	if len(used) < 2 {
		t.Errorf("the 4 pods of 100 milli took GPUs %v, want at least 2 of the node's 8 GPUs (best fit would stack them on GPU 0)", used)
	}
}

func TestRun_RandomPutsASharedGPUPodOnlyOnAGPUWhoseFreeShareStillFitsIt(t *testing.T) {
	pods := []gpuPod{{"a", 1, 600}, {"b", 1, 600}, {"c", 1, 300}, {"d", 1, 300}}
	allocations := allocationsOnOneNode(t, "alibaba-random", 2, pods, "3", "0.9")

	if len(allocations) != 4 {
		t.Fatalf("allocations = %v, want all 4 pods placed (each of the two GPUs can hold a 600 and a 300 milli pod)", allocations)
	}
	taken := map[string]int{}
	for _, allocation := range allocations {
		for key, milli := range allocation.(map[string]any) {
			if strings.HasPrefix(key, "gpu#") {
				value, err := strconv.Atoi(milli.(string))
				if err != nil {
					t.Fatalf("the allocation %v has a share that is not a number: %v", allocation, err)
				}
				taken[key] += value
			}
		}
	}
	for gpu, milli := range taken {
		if milli > 1000 {
			t.Errorf("%s was given %d milli in all, want at most 1000", gpu, milli)
		}
	}
}

func TestRun_RandomWritesARecordWhoseHeaderNamesTheRandomScheduler(t *testing.T) {
	run := runScheduler(t, "alibaba-random", identicalGPUNodes(2), wholeGPUPods(1), "5", "0.5")

	if got := nested(run.header, "scheduler", "profile"); got != "Random" {
		t.Errorf("scheduler profile = %v, want Random", got)
	}
}

func TestRun_RandomPlacesPodsOnlyOnNodesThatCanHoldThem(t *testing.T) {
	cpuOnlyNode := func(name string) string {
		return fmt.Sprintf("apiVersion: v1\nkind: Node\nmetadata:\n  name: %s\nstatus:\n  capacity:\n    cpu: 8000m\n    memory: 8192Mi\n    pods: '110'\n---\n", name)
	}
	var nodes strings.Builder
	for i := 0; i < 19; i++ {
		nodes.WriteString(cpuOnlyNode(fmt.Sprintf("cpu%02d", i)))
	}
	nodes.WriteString("apiVersion: v1\nkind: Node\nmetadata:\n  name: gpu\nstatus:\n  capacity:\n    alibabacloud.com/gpu-count: '4'\n    cpu: 64000m\n    memory: 65536Mi\n    pods: '110'\n")
	run := runScheduler(t, "alibaba-random", nodes.String(), wholeGPUPods(1), "5", "0.5")

	distinct := map[string]bool{}
	for _, node := range placements(run) {
		if node != "" {
			distinct[node] = true
		}
	}
	if len(placements(run)) == 0 {
		t.Fatalf("no pod was placed")
	}
	if len(distinct) != 1 {
		t.Errorf("the pods that ask for a GPU were placed on %v, want only the one node with GPUs", distinct)
	}
}

func placementsAndAllocations(run *fakeRun) []string {
	var out []string
	for _, tr := range run.transitions {
		switch {
		case tr["operation"] == "assign_node" && tr["state"] == "assigned_node":
			out = append(out, fmt.Sprint("node ", tr["after"]))
		case tr["operation"] == "assign_node" && tr["state"] == "allocated_resource":
			out = append(out, fmt.Sprint("gpus ", tr["after"]))
		}
	}
	return out
}

func TestRun_RandomPlacesEveryPodOnTheSameNodeAndGPUForTheSameSeedAndElsewhereForAnotherSeed(t *testing.T) {
	place := func(seed string) []string {
		return placementsAndAllocations(runScheduler(t, "alibaba-random", identicalNodesWithGPUs(30, 4), gpuPods(1, 100), seed, "0.05"))
	}

	first, again, other := place("5"), place("5"), place("6")

	if len(first) != 120 {
		t.Fatalf("placements and allocations = %d, want 120 (the 60 pods of 100 milli the 5%% of 120 GPUs add up to, each a node and a GPU share)", len(first))
	}
	if !reflect.DeepEqual(first, again) {
		t.Errorf("placements for the same seed differ: %v, then %v", first, again)
	}
	if reflect.DeepEqual(first, other) {
		t.Errorf("placements for seeds 5 and 6 are the same: %v", first)
	}
}
