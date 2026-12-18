package main

import (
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
