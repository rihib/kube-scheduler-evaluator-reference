package main

import (
	"bytes"
	"fmt"
	"reflect"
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
	}, &stdout, &stderr, store.factory, fakeCommit)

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
