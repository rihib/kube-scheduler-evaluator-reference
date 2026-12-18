package main

import (
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestRun_GpuClusteringPlacesAPodOnTheIdleNodeWithTheFewestGPUs(t *testing.T) {
	nodes := nodeWithCPUAndGPUs("x-two-gpus", 64000, 2) + nodeWithCPUAndGPUs("y-eight-gpus", 64000, 8)

	run := runScheduler(t, "gpuclustering", nodes, gpuPods(1, 400), "2", "0.5")

	got := placements(run)
	if len(got) == 0 {
		t.Fatalf("no pod was placed")
	}
	if !strings.HasSuffix(got[0], "x-two-gpus") {
		t.Errorf("the first pod was placed on %q, want x-two-gpus (a node with no GPU Pod scores 25 plus 25*(8000 - its free GPU share)/8000: 43 on x-two-gpus, 25 on y-eight-gpus; with this seed y-eight-gpus has the smaller name after the nodes are renamed, and a score of 0 everywhere would put the pod there)", got[0])
	}
}

func TestRun_GpuClusteringPlacesAPodOnTheNodeWithTheSmallestNameAmongEqualScoresOfMoreNodesThanOneScoringPassCovers(t *testing.T) {
	run := runScheduler(t, "gpuclustering", identicalGPUNodes(250), wholeGPUPods(1), "5", "0.02")

	got := placements(run)

	if len(got) == 0 {
		t.Fatalf("no pod was placed")
	}
	if smallest := smallestNodeName(run); got[0] != smallest {
		t.Errorf("the first pod was placed on %q, want %q (the node with the smallest name among the 250 that score alike)", got[0], smallest)
	}
}

func TestConvert_WritesAGpuClusteringRecordWhoseHeaderNamesTheSchedulerTheEvaluatorsRecordHas(t *testing.T) {
	out := t.TempDir()

	code, stderr := convertSmallOf(t, "gpuclustering", out)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	header := readJSONL(t, filepath.Join(out, "original-simulator-gpuclustering.jsonl"))[0]
	if got := nested(header, "scheduler", "profile"); got != "GpuClustering" {
		t.Errorf("scheduler profile = %v, want GpuClustering", got)
	}
	if got := nested(header, "scenario_id"); got != "scenario-fgd-sim-crosscheck-gpuclustering" {
		t.Errorf("scenario id = %v, want the one the evaluator's record has", got)
	}
}

func TestRun_GpuClusteringPutsASharedGPUPodOnAGPUWhoseFreeShareIsExactlyWhatItAsksFor(t *testing.T) {
	allocations := allocationsOnOneNode(t, "gpuclustering", 2, []gpuPod{{"p700", 1, 700}, {"p300", 1, 300}}, "2", "0.5")

	want := []any{
		map[string]any{"cpu": "1", "gpu#0": "700", "memory": "1Gi"},
		map[string]any{"cpu": "1", "gpu#0": "300", "memory": "1Gi"},
	}
	if !reflect.DeepEqual(allocations, want) {
		t.Errorf("allocations in the order the pods were tried (700, then 300 milli) = %v, want %v (the 300 milli pod takes GPU 0, whose 300 milli free is exactly what it asks for, not the idle GPU 1)", allocations, want)
	}
}

func TestRun_GpuClusteringRandomTieBreakPlacesTheFirstPodOnANodeOtherThanTheSmallestNameAmongEqualScores(t *testing.T) {
	run := runScheduler(t, "gpuclustering-random-tie-break", identicalGPUNodes(250), wholeGPUPods(1), "5", "0.02")

	got := placements(run)

	if len(got) == 0 {
		t.Fatalf("no pod was placed")
	}
	if smallest := smallestNodeName(run); got[0] == smallest {
		t.Errorf("the first pod was placed on %q, the node with the smallest name, want a node drawn at random among the 250 nodes that score alike", smallest)
	}
}

func TestRun_GpuClusteringRandomTieBreakWritesARecordWhoseHeaderTellsItFromGpuClustering(t *testing.T) {
	random := runScheduler(t, "gpuclustering-random-tie-break", identicalGPUNodes(2), wholeGPUPods(1), "5", "0.5")
	plain := runScheduler(t, "gpuclustering", identicalGPUNodes(2), wholeGPUPods(1), "5", "0.5")

	got, plainProfile := nested(random.header, "scheduler", "profile"), nested(plain.header, "scheduler", "profile")

	if got != "GpuClusteringRandomTieBreak" {
		t.Errorf("scheduler profile = %v, want GpuClusteringRandomTieBreak", got)
	}
	if plainProfile != "GpuClustering" {
		t.Errorf("GpuClustering's scheduler profile = %v, want GpuClustering", plainProfile)
	}
}

func gpuPodYAML(name string, count, milli int) string {
	return fmt.Sprintf("apiVersion: v1\nkind: Pod\nmetadata:\n  name: %s\n  annotations:\n    alibabacloud.com/gpu-count: '%d'\n    alibabacloud.com/gpu-milli: '%d'\nspec:\n  containers:\n  - name: main\n    resources:\n      requests:\n        cpu: 1000m\n        memory: 1024Mi\n", name, count, milli)
}

func TestRun_GpuClusteringKeepsAPodOffANodeThatHoldsAGPUPodOfAnotherKind(t *testing.T) {
	nodes := nodeWithCPUAndGPUs("x-two-gpus", 64000, 2) + nodeWithCPUAndGPUs("y-eight-gpus", 64000, 8)
	pods := gpuPodYAML("whole", 1, 1000) + "---\n" + gpuPodYAML("share", 1, 400)

	run := runScheduler(t, "gpuclustering", nodes, pods, "1", "0.15")

	got := placements(run)
	if len(got) != 2 {
		t.Fatalf("placements = %v, want 2", got)
	}
	if !strings.HasSuffix(got[0], "x-two-gpus") || !strings.HasSuffix(got[1], "y-eight-gpus") {
		t.Errorf("placements = %v, want the first pod on x-two-gpus and the second on y-eight-gpus (the first pod leaves x-two-gpus holding one kind of GPU pod, so a pod of the other kind scores 21 or 20 there, the share of its GPUs in use alone, and 25 on the idle y-eight-gpus; ignoring the kind it would score 46 or 45 on x-two-gpus)", got)
	}
}

func TestRun_GpuClusteringPlacesACPUOnlyPodOnTheNodeWithTheSmallestName(t *testing.T) {
	nodes := nodeWithCPUAndGPUs("a-eight-gpus", 64000, 8) + nodeWithCPUAndGPUs("b-one-gpu", 64000, 1)

	run := runScheduler(t, "gpuclustering", nodes, cpuOnlyPod("cpu-only")+"---\n"+gpuPods(1, 400), "1", "0.5")

	got := nodeOfTaskInGroup(run, "cpu-only")
	if smallest := smallestNodeName(run); got != smallest {
		t.Errorf("the CPU-only pod was placed on %q, want %q (every node scores a CPU-only pod 0, where the node with fewer GPUs would score higher otherwise, so the node with the smallest name takes it)", got, smallest)
	}
}
