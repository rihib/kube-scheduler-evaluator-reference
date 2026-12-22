package main

import (
	"bytes"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func nodeWithCPUAndGPUs(name string, cpuMilli, gpus int) string {
	return fmt.Sprintf("apiVersion: v1\nkind: Node\nmetadata:\n  name: %s\nstatus:\n  capacity:\n    alibabacloud.com/gpu-count: '%d'\n    cpu: %dm\n    memory: 524288Mi\n    pods: '110'\n---\n", name, gpus, cpuMilli)
}

func TestRun_BestFitPlacesAPodOnTheNodeThatWouldHaveTheLeastCPUAndGPUShareLeft(t *testing.T) {
	nodes := nodeWithCPUAndGPUs("a-large", 64000, 1) + nodeWithCPUAndGPUs("b-small", 8000, 1)

	run := runScheduler(t, "bestfit", nodes, wholeGPUPods(1), "5", "0.5")

	got := placements(run)
	if len(got) != 1 {
		t.Fatalf("placements = %v, want 1", got)
	}
	if !strings.HasSuffix(got[0], "b-small") {
		t.Errorf("the pod was placed on %q, want b-small (it would have 7000 milli CPU left there, 63000 on a-large; the name a-large is the smaller)", got[0])
	}
}

func TestConvert_WritesABestFitRecordWhoseHeaderNamesTheSchedulerTheEvaluatorsRecordHas(t *testing.T) {
	out := t.TempDir()

	code, stderr := convertSmallOf(t, "bestfit", out)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	header := readJSONL(t, filepath.Join(out, "original-simulator-bestfit.jsonl"))[0]
	if got := nested(header, "scheduler", "profile"); got != "BestFit" {
		t.Errorf("scheduler profile = %v, want BestFit", got)
	}
	if got := nested(header, "scenario_id"); got != "scenario-fgd-sim-crosscheck-bestfit" {
		t.Errorf("scenario id = %v, want the one the evaluator's record has", got)
	}
}

func TestRun_BestFitPlacesAPodOnTheNodeWithTheSmallestNameAmongEqualScoresOfMoreNodesThanOneScoringPassCovers(t *testing.T) {
	run := runScheduler(t, "bestfit", identicalGPUNodes(250), wholeGPUPods(1), "5", "0.02")

	got := placements(run)

	if len(got) == 0 {
		t.Fatalf("no pod was placed")
	}
	if smallest := smallestNodeName(run); got[0] != smallest {
		t.Errorf("the first pod was placed on %q, want %q (the node with the smallest name among the 250 that score alike)", got[0], smallest)
	}
}

func TestRun_BestFitPutsASharedGPUPodOnAGPUWhoseFreeShareIsExactlyWhatItAsksFor(t *testing.T) {
	allocations := allocationsOnOneNode(t, "bestfit", 2, []gpuPod{{"p700", 1, 700}, {"p300", 1, 300}}, "2", "0.5")

	want := []any{
		map[string]any{"cpu": "1", "gpu#0": "700", "memory": "1Gi"},
		map[string]any{"cpu": "1", "gpu#0": "300", "memory": "1Gi"},
	}
	if !reflect.DeepEqual(allocations, want) {
		t.Errorf("allocations in the order the pods were tried (700, then 300 milli) = %v, want %v (the 300 milli pod takes GPU 0, whose 300 milli free is exactly what it asks for, not the idle GPU 1)", allocations, want)
	}
}

func TestRun_BestFitStillPlacesAPodWhenTheNodesAreLargerThanTheSizeItsScoreAssumes(t *testing.T) {
	nodes := nodeWithCPUAndGPUs("a-huge", 512000, 1) + nodeWithCPUAndGPUs("b-large", 300000, 1)
	nodesPath, podsPath := writeFile(t, "openb_nodes.yaml", nodes), writeFile(t, "openb_pods.yaml", wholeGPUPods(1))
	store := &fakeRecordStore{}
	var stdout, stderr bytes.Buffer
	finished := make(chan int, 1)

	go func() {
		finished <- run([]string{"run", "--nodes=" + nodesPath, "--pods=" + podsPath, "--seed=5", "--inflation=0.5", "--schedulers=bestfit"}, &stdout, &stderr, store.factory, fakeCommit, nil, nil)
	}()

	select {
	case code := <-finished:
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("the run did not finish in 20 seconds: a score below 0 or above 100 makes kube-scheduler fail every attempt to place the pod")
	}
	got := placements(store.runs[0])
	if len(got) != 1 || !strings.HasSuffix(got[0], "b-large") {
		t.Errorf("placements = %v, want the pod on b-large (the node with the least CPU left)", got)
	}
}

func TestRun_BestFitRandomTieBreakPlacesTheFirstPodOnANodeOtherThanTheSmallestNameAmongEqualScores(t *testing.T) {
	run := runScheduler(t, "bestfit-random-tie-break", identicalGPUNodes(250), wholeGPUPods(1), "5", "0.02")

	got := placements(run)

	if len(got) == 0 {
		t.Fatalf("no pod was placed")
	}
	if smallest := smallestNodeName(run); got[0] == smallest {
		t.Errorf("the first pod was placed on %q, the node with the smallest name, want a node drawn at random among the 250 nodes that score alike", smallest)
	}
}

func TestRun_BestFitRandomTieBreakWritesARecordWhoseHeaderTellsItFromBestFit(t *testing.T) {
	random := runScheduler(t, "bestfit-random-tie-break", identicalGPUNodes(2), wholeGPUPods(1), "5", "0.5")
	plain := runScheduler(t, "bestfit", identicalGPUNodes(2), wholeGPUPods(1), "5", "0.5")

	got, plainProfile := nested(random.header, "scheduler", "profile"), nested(plain.header, "scheduler", "profile")

	if got != "BestFitRandomTieBreak" {
		t.Errorf("scheduler profile = %v, want BestFitRandomTieBreak", got)
	}
	if plainProfile != "BestFit" {
		t.Errorf("BestFit's scheduler profile = %v, want BestFit", plainProfile)
	}
}
