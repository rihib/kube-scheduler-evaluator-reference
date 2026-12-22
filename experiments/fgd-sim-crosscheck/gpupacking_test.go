package main

import (
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestRun_GpuPackingPlacesAPodOnTheNodeWithTheFewestGPUsWhenEveryNodeIsIdle(t *testing.T) {
	nodes := nodeWithCPUAndGPUs("a-eight-gpus", 64000, 8) + nodeWithCPUAndGPUs("b-one-gpu", 64000, 1)

	run := runScheduler(t, "gpupacking", nodes, gpuPods(1, 400), "6", "0.5")

	got := placements(run)
	if len(got) == 0 {
		t.Fatalf("no pod was placed")
	}
	if !strings.HasSuffix(got[0], "b-one-gpu") {
		t.Errorf("the first pod was placed on %q, want b-one-gpu (an idle node scores 33 minus its number of idle GPUs: 32 on b-one-gpu, 25 on a-eight-gpus; with this seed the nodes are renamed so that a-eight-gpus has the smaller name, and a score of 0 everywhere would put the pod there)", got[0])
	}
}

func TestRun_GpuPackingPlacesAPodOnTheGPUAlreadyInUseInsteadOfAnIdleNode(t *testing.T) {
	nodes := nodeWithCPUAndGPUs("a-two-gpus", 64000, 2) + nodeWithCPUAndGPUs("b-one-gpu", 64000, 1)

	run := runScheduler(t, "gpupacking", nodes, gpuPods(2, 400), "2", "0.5")

	got := placements(run)
	if len(got) < 2 {
		t.Fatalf("placements = %v, want at least 2", got)
	}
	if !strings.HasSuffix(got[1], "b-one-gpu") {
		t.Errorf("the second pod was placed on %q, want b-one-gpu (its GPU has 600 milli left after the first pod and scores 94; a-two-gpus is idle and scores 31; with this seed a-two-gpus has the smaller name after the nodes are renamed)", got[1])
	}
}

func TestConvert_WritesAGpuPackingRecordWhoseHeaderNamesTheSchedulerTheEvaluatorsRecordHas(t *testing.T) {
	out := t.TempDir()

	code, stderr := convertSmallOf(t, "gpupacking", out)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	header := readJSONL(t, filepath.Join(out, "original-simulator-gpupacking.jsonl"))[0]
	if got := nested(header, "scheduler", "profile"); got != "GpuPacking" {
		t.Errorf("scheduler profile = %v, want GpuPacking", got)
	}
	if got := nested(header, "scenario_id"); got != "scenario-fgd-sim-crosscheck-gpupacking" {
		t.Errorf("scenario id = %v, want the one the evaluator's record has", got)
	}
}

func TestRun_GpuPackingPlacesAPodOnTheNodeWithTheSmallestNameAmongEqualScoresOfMoreNodesThanOneScoringPassCovers(t *testing.T) {
	run := runScheduler(t, "gpupacking", identicalGPUNodes(250), wholeGPUPods(1), "5", "0.02")

	got := placements(run)

	if len(got) == 0 {
		t.Fatalf("no pod was placed")
	}
	if smallest := smallestNodeName(run); got[0] != smallest {
		t.Errorf("the first pod was placed on %q, want %q (the node with the smallest name among the 250 that score alike)", got[0], smallest)
	}
}

func TestRun_GpuPackingPutsASharedGPUPodOnAGPUWhoseFreeShareIsExactlyWhatItAsksFor(t *testing.T) {
	allocations := allocationsOnOneNode(t, "gpupacking", 2, []gpuPod{{"p700", 1, 700}, {"p300", 1, 300}}, "2", "0.5")

	want := []any{
		map[string]any{"cpu": "1", "gpu#0": "700", "memory": "1Gi"},
		map[string]any{"cpu": "1", "gpu#0": "300", "memory": "1Gi"},
	}
	if !reflect.DeepEqual(allocations, want) {
		t.Errorf("allocations in the order the pods were tried (700, then 300 milli) = %v, want %v (the 300 milli pod takes GPU 0, whose 300 milli free is exactly what it asks for, not the idle GPU 1)", allocations, want)
	}
}

func TestRun_GpuPackingPlacesACPUOnlyPodOnTheNodeWithTheSmallestName(t *testing.T) {
	nodes := nodeWithCPUAndGPUs("a-eight-gpus", 64000, 8) + nodeWithCPUAndGPUs("b-one-gpu", 64000, 1)

	run := runScheduler(t, "gpupacking", nodes, cpuOnlyPod("cpu-only")+"---\n"+gpuPods(1, 400), "1", "0.5")

	got := nodeOfTaskInGroup(run, "cpu-only")
	if smallest := smallestNodeName(run); got != smallest {
		t.Errorf("the CPU-only pod was placed on %q, want %q (every node scores a CPU-only pod 0, so the node with the smallest name takes it)", got, smallest)
	}
}

func cpuOnlyPod(name string) string {
	return fmt.Sprintf("apiVersion: v1\nkind: Pod\nmetadata:\n  name: %s\nspec:\n  containers:\n  - name: main\n    resources:\n      requests:\n        cpu: 1000m\n        memory: 1024Mi\n", name)
}

func nodeOfTaskInGroup(run *fakeRun, group string) string {
	instance := ""
	for _, tr := range run.transitions {
		if tr["operation"] == "create_task" && nested(tr, "task_immutable", "group") == group {
			instance = tr["component_id"].(string)
		}
	}
	for _, tr := range run.transitions {
		if tr["operation"] == "assign_node" && tr["state"] == "assigned_node" && tr["component_id"] == instance {
			return tr["after"].(string)
		}
	}
	return ""
}

func TestRun_GpuPackingRandomTieBreakPlacesTheFirstPodOnANodeOtherThanTheSmallestNameAmongEqualScores(t *testing.T) {
	run := runScheduler(t, "gpupacking-random-tie-break", identicalGPUNodes(250), wholeGPUPods(1), "5", "0.02")

	got := placements(run)

	if len(got) == 0 {
		t.Fatalf("no pod was placed")
	}
	if smallest := smallestNodeName(run); got[0] == smallest {
		t.Errorf("the first pod was placed on %q, the node with the smallest name, want a node drawn at random among the 250 nodes that score alike", smallest)
	}
}

func TestRun_GpuPackingRandomTieBreakWritesARecordWhoseHeaderTellsItFromGpuPacking(t *testing.T) {
	random := runScheduler(t, "gpupacking-random-tie-break", identicalGPUNodes(2), wholeGPUPods(1), "5", "0.5")
	plain := runScheduler(t, "gpupacking", identicalGPUNodes(2), wholeGPUPods(1), "5", "0.5")

	got, plainProfile := nested(random.header, "scheduler", "profile"), nested(plain.header, "scheduler", "profile")

	if got != "GpuPackingRandomTieBreak" {
		t.Errorf("scheduler profile = %v, want GpuPackingRandomTieBreak", got)
	}
	if plainProfile != "GpuPacking" {
		t.Errorf("GpuPacking's scheduler profile = %v, want GpuPacking", plainProfile)
	}
}
