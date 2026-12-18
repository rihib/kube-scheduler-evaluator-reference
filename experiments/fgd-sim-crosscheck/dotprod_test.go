package main

import (
	"path/filepath"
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
