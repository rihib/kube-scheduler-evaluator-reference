package main

import (
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestRun_DotProdPlacesAPodOnTheNodeWhoseGPUShareLeftMakesTheSmallerDotProductWithThePods(t *testing.T) {
	nodes := nodeWithCPUAndGPUs("a-eight-gpus", 64000, 8) + nodeWithCPUAndGPUs("b-one-gpu", 64000, 1)

	run := runScheduler(t, "dotprod", nodes, wholeGPUPods(1), "5", "0.5")

	got := placements(run)
	if len(got) == 0 {
		t.Fatalf("no pod was placed")
	}
	if !strings.HasSuffix(got[0], "b-one-gpu") {
		t.Errorf("the first pod was placed on %q, want b-one-gpu (8000 milli GPU share left makes a larger dot product with the pod's 1000 milli than 1000 does, so a-eight-gpus scores 93 and b-one-gpu 99; the name a-eight-gpus is the smaller)", got[0])
	}
}

func TestConvert_WritesADotProdRecordWhoseHeaderNamesTheSchedulerTheEvaluatorsRecordHas(t *testing.T) {
	out := t.TempDir()

	code, stderr := convertSmallOf(t, "dotprod", out)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	header := readJSONL(t, filepath.Join(out, "original-simulator-dotprod.jsonl"))[0]
	if got := nested(header, "scheduler", "profile"); got != "DotProd" {
		t.Errorf("scheduler profile = %v, want DotProd", got)
	}
	if got := nested(header, "scenario_id"); got != "scenario-fgd-sim-crosscheck-dotprod" {
		t.Errorf("scenario id = %v, want the one the evaluator's record has", got)
	}
}

func TestRun_DotProdPlacesAPodOnTheNodeWithTheSmallestNameAmongEqualScoresOfMoreNodesThanOneScoringPassCovers(t *testing.T) {
	run := runScheduler(t, "dotprod", identicalGPUNodes(250), wholeGPUPods(1), "5", "0.02")

	got := placements(run)

	if len(got) == 0 {
		t.Fatalf("no pod was placed")
	}
	if smallest := smallestNodeName(run); got[0] != smallest {
		t.Errorf("the first pod was placed on %q, want %q (the node with the smallest name among the 250 that score alike)", got[0], smallest)
	}
}

func TestRun_DotProdPutsASharedGPUPodOnAGPUWhoseFreeShareIsExactlyWhatItAsksFor(t *testing.T) {
	allocations := allocationsOnOneNode(t, "dotprod", 2, []gpuPod{{"p700", 1, 700}, {"p300", 1, 300}}, "2", "0.5")

	want := []any{
		map[string]any{"cpu": "1", "gpu#0": "700", "memory": "1Gi"},
		map[string]any{"cpu": "1", "gpu#0": "300", "memory": "1Gi"},
	}
	if !reflect.DeepEqual(allocations, want) {
		t.Errorf("allocations in the order the pods were tried (700, then 300 milli) = %v, want %v (the 300 milli pod takes GPU 0, whose 300 milli free is exactly what it asks for, not the idle GPU 1)", allocations, want)
	}
}

func TestRun_DotProdRandomTieBreakPlacesTheFirstPodOnANodeOtherThanTheSmallestNameAmongEqualScores(t *testing.T) {
	run := runScheduler(t, "dotprod-random-tie-break", identicalGPUNodes(250), wholeGPUPods(1), "5", "0.02")

	got := placements(run)

	if len(got) == 0 {
		t.Fatalf("no pod was placed")
	}
	if smallest := smallestNodeName(run); got[0] == smallest {
		t.Errorf("the first pod was placed on %q, the node with the smallest name, want a node drawn at random among the 250 nodes that score alike", smallest)
	}
}

func TestRun_DotProdRandomTieBreakWritesARecordWhoseHeaderTellsItFromDotProd(t *testing.T) {
	random := runScheduler(t, "dotprod-random-tie-break", identicalGPUNodes(2), wholeGPUPods(1), "5", "0.5")
	plain := runScheduler(t, "dotprod", identicalGPUNodes(2), wholeGPUPods(1), "5", "0.5")

	got, plainProfile := nested(random.header, "scheduler", "profile"), nested(plain.header, "scheduler", "profile")

	if got != "DotProdRandomTieBreak" {
		t.Errorf("scheduler profile = %v, want DotProdRandomTieBreak", got)
	}
	if plainProfile != "DotProd" {
		t.Errorf("DotProd's scheduler profile = %v, want DotProd", plainProfile)
	}
}
