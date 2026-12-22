package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator/cmd/evaluator"
)

type fakeRecordStore struct {
	mu   sync.Mutex
	runs []*fakeRun
}

type fakeRun struct {
	scenarioID  string
	header      map[string]any
	transitions []map[string]any
}

func (s *fakeRecordStore) factory(info evaluator.RecordRunInfo) (evaluator.RecordWriter, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	run := &fakeRun{scenarioID: info.ScenarioID}
	s.runs = append(s.runs, run)
	return &fakeRecordWriter{run: run}, nil
}

type fakeRecordWriter struct {
	run         *fakeRun
	wroteHeader bool
}

func (w *fakeRecordWriter) WriteLine(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		return err
	}
	if !w.wroteHeader {
		w.wroteHeader = true
		w.run.header = m
		return nil
	}
	w.run.transitions = append(w.run.transitions, m)
	return nil
}

func (w *fakeRecordWriter) Close() error { return nil }

func fakeCommit() (string, error) { return "fake-reference-commit", nil }

func smallInput(t *testing.T) (nodesPath, podsPath string) {
	t.Helper()
	dir, err := filepath.Abs(filepath.Join("testdata", "openb_pod_list_small"))
	if err != nil {
		t.Fatalf("failed to make the testdata path absolute: %v", err)
	}
	return filepath.Join(dir, "openb_node_list_gpu_node.yaml"), filepath.Join(dir, "openb_pod_list_small.yaml")
}

func runOnSmallInput(t *testing.T, extraArgs ...string) (*fakeRecordStore, int, string) {
	t.Helper()
	nodesPath, podsPath := smallInput(t)
	store := &fakeRecordStore{}
	var stdout, stderr bytes.Buffer
	args := append([]string{"run", "--nodes=" + nodesPath, "--pods=" + podsPath}, extraArgs...)
	code := run(args, &stdout, &stderr, store.factory, fakeCommit, nil, nil)
	return store, code, stderr.String()
}

func nested(m map[string]any, keys ...string) any {
	var current any = m
	for _, k := range keys {
		next, ok := current.(map[string]any)
		if !ok {
			return nil
		}
		current = next[k]
	}
	return current
}

func TestRun_RunWritesAnFGDAndANameOrderRecordWhoseHeadersNameTheEnvironmentTheInputAndTheSettings(t *testing.T) {
	store, code, stderr := runOnSmallInput(t)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	if len(store.runs) != 2 {
		t.Fatalf("run count = %d, want 2 (FGD, then the name-order scheduler for Alibaba-shaped input)", len(store.runs))
	}
	wantInput := map[string]any{
		"id":   "openb_pod_list_small",
		"seed": "42",
		"params": map[string]any{
			"environment": "evaluator",
			"inflation":   "1.3",
			"delta":       "1s",
		},
	}
	for i, profile := range []string{"FGD", "NameOrder"} {
		header := store.runs[i].header
		if got := header["input"]; !reflect.DeepEqual(got, wantInput) {
			t.Errorf("run %d: header input = %v, want %v", i, got, wantInput)
		}
		if got := nested(header, "scheduler", "profile"); got != profile {
			t.Errorf("run %d: scheduler profile = %v, want %s", i, got, profile)
		}
		if got := nested(header, "execution", "caller_commit"); got != "fake-reference-commit" {
			t.Errorf("run %d: caller commit = %v, want the reference commit", i, got)
		}
	}
}

func TestRun_RunRejectsEveryPodNoNodeCanHoldAndLeavesNoInstancePending(t *testing.T) {
	store, code, stderr := runOnSmallInput(t)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	if len(store.runs) != 2 {
		t.Fatalf("run count = %d, want 2", len(store.runs))
	}

	for i, run := range store.runs {
		rejected := 0
		lastStatus := map[string]any{}
		for _, tr := range run.transitions {
			if tr["state"] != "instance_status" {
				continue
			}
			lastStatus[tr["component_id"].(string)] = tr["after"]
			if tr["operation"] == "reject" {
				rejected++
			}
		}
		if rejected == 0 {
			t.Errorf("run %d: no instance was rejected, want the pods no node can hold (the input has pods only one node model can hold) to be", i)
		}
		if len(lastStatus) != 43 {
			t.Errorf("run %d: instances = %d, want 43 (the 28 pods and the 15 added)", i, len(lastStatus))
		}
		for instance, status := range lastStatus {
			if status != "running" && status != "rejected" {
				t.Errorf("run %d: instance %s ends %v, want running or rejected", i, instance, status)
			}
		}
	}
}

func TestRun_RefusesWithoutRunningWhenAFlagValueCannotMakeAnInput(t *testing.T) {
	cases := []struct{ name, flag string }{
		{"inflation が 0", "--inflation=0"},
		{"inflation が負", "--inflation=-1"},
		{"inflation が NaN", "--inflation=NaN"},
		{"inflation が +Inf", "--inflation=+Inf"},
		{"delta が 0", "--delta=0s"},
		{"delta が負", "--delta=-1s"},
		{"スケジューラが無い", "--schedulers=nonexistent"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, code, stderr := runOnSmallInput(t, tc.flag)

			if code != 2 {
				t.Errorf("exit code = %d, want 2 (stderr: %s)", code, stderr)
			}
			if len(store.runs) != 0 {
				t.Errorf("run count = %d, want 0", len(store.runs))
			}
		})
	}
}

func TestRun_RefusesAPodFileThatIsNotAnOpenbTrace(t *testing.T) {
	nodesPath, podsPath := smallInput(t)
	copied := filepath.Join(t.TempDir(), "pods.yaml")
	data, err := os.ReadFile(podsPath)
	if err != nil {
		t.Fatalf("failed to read the pods: %v", err)
	}
	if err := os.WriteFile(copied, data, 0o644); err != nil {
		t.Fatalf("failed to write the pods: %v", err)
	}
	store := &fakeRecordStore{}
	var stdout, stderr bytes.Buffer

	code := run([]string{"run", "--nodes=" + nodesPath, "--pods=" + copied}, &stdout, &stderr, store.factory, fakeCommit, nil, nil)

	if code != 2 || len(store.runs) != 0 {
		t.Errorf("exit code = %d, run count = %d, want 2 and 0 (stderr: %s)", code, len(store.runs), stderr.String())
	}
}

func TestRun_RefusesAnUnknownEntry(t *testing.T) {
	var stdout, stderr bytes.Buffer

	for _, args := range [][]string{nil, {"nonexistent"}} {
		if code := run(args, &stdout, &stderr, nil, nil, nil, nil); code != 2 {
			t.Errorf("run(%v): exit code = %d, want 2", args, code)
		}
	}
	if !strings.Contains(stderr.String(), "run") {
		t.Errorf("stderr = %q, want it to name the entries", stderr.String())
	}
}

func writeFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("failed to write %s: %v", path, err)
	}
	return path
}

func TestRun_RunPlacesAPodOnTheNodeWithTheSmallestNameAmongEqualScoresOfMoreNodesThanOneScoringPassCovers(t *testing.T) {
	for _, tc := range []struct{ scheduler, profile string }{{"fgd", "FGD"}, {"alibaba-name-order", "NameOrder"}} {
		t.Run(tc.scheduler, func(t *testing.T) {
			var nodes strings.Builder
			for i := 0; i < 250; i++ {
				nodes.WriteString(fmt.Sprintf("apiVersion: v1\nkind: Node\nmetadata:\n  name: n%03d\nstatus:\n  capacity:\n    alibabacloud.com/gpu-count: '1'\n    cpu: 8000m\n    memory: 8192Mi\n    pods: '110'\n---\n", i))
			}
			pod := "apiVersion: v1\nkind: Pod\nmetadata:\n  name: gpu\n  annotations:\n    alibabacloud.com/gpu-count: '1'\n    alibabacloud.com/gpu-milli: '1000'\nspec:\n  containers:\n  - name: main\n    resources:\n      requests:\n        cpu: 1000m\n        memory: 1024Mi\n"
			store := &fakeRecordStore{}
			var stdout, stderr bytes.Buffer

			code := run([]string{
				"run", "--nodes=" + writeFile(t, "openb_nodes.yaml", nodes.String()), "--pods=" + writeFile(t, "openb_pods.yaml", pod),
				"--seed=5", "--inflation=0.02", "--schedulers=" + tc.scheduler,
			}, &stdout, &stderr, store.factory, fakeCommit, nil, nil)

			if code != 0 {
				t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
			}
			if got := nested(store.runs[0].header, "scheduler", "profile"); got != tc.profile {
				t.Errorf("scheduler profile = %v, want %s", got, tc.profile)
			}
			var smallest, placedOn string
			for _, tr := range store.runs[0].transitions {
				switch {
				case tr["operation"] == "register_node" && tr["state"] == "node_information":
					if name := tr["component_id"].(string); smallest == "" || name < smallest {
						smallest = name
					}
				case tr["operation"] == "assign_node" && tr["state"] == "assigned_node" && placedOn == "":
					placedOn = tr["after"].(string)
				}
			}
			if placedOn != smallest {
				t.Errorf("the first pod was placed on %q, want %q (the node with the smallest name)", placedOn, smallest)
			}
		})
	}
}

type gpuPod struct {
	name        string
	gpuCount    int
	milliPerGPU int
}

func nameOrderAllocationsOnOneNode(t *testing.T, gpus int, pods []gpuPod, seed string, inflation string) []any {
	t.Helper()
	return allocationsOnOneNode(t, "alibaba-name-order", gpus, pods, seed, inflation)
}

func allocationsOnOneNode(t *testing.T, scheduler string, gpus int, pods []gpuPod, seed string, inflation string) []any {
	t.Helper()
	node := fmt.Sprintf("apiVersion: v1\nkind: Node\nmetadata:\n  name: n0\nstatus:\n  capacity:\n    alibabacloud.com/gpu-count: '%d'\n    cpu: 64000m\n    memory: 65536Mi\n    pods: '110'\n", gpus)
	var podYAMLs []string
	for _, p := range pods {
		podYAMLs = append(podYAMLs, fmt.Sprintf("apiVersion: v1\nkind: Pod\nmetadata:\n  name: %s\n  annotations:\n    alibabacloud.com/gpu-count: '%d'\n    alibabacloud.com/gpu-milli: '%d'\nspec:\n  containers:\n  - name: main\n    resources:\n      requests:\n        cpu: 1000m\n        memory: 1024Mi\n", p.name, p.gpuCount, p.milliPerGPU))
	}
	store := &fakeRecordStore{}
	var stdout, stderr bytes.Buffer

	code := run([]string{
		"run", "--nodes=" + writeFile(t, "openb_nodes.yaml", node), "--pods=" + writeFile(t, "openb_pods.yaml", strings.Join(podYAMLs, "---\n")),
		"--seed=" + seed, "--inflation=" + inflation, "--schedulers=" + scheduler,
	}, &stdout, &stderr, store.factory, fakeCommit, nil, nil)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	var allocations []any
	for _, tr := range store.runs[0].transitions {
		if tr["state"] == "allocated_resource" && tr["operation"] == "assign_node" {
			allocations = append(allocations, tr["after"])
		}
	}
	return allocations
}

func TestRun_NameOrderPutsASharedGPUPodOnTheGPUWithTheLeastFreeShareThatStillFitsIt(t *testing.T) {
	allocations := nameOrderAllocationsOnOneNode(t, 2, []gpuPod{{"p400", 1, 400}, {"p700", 1, 700}, {"p200", 1, 200}}, "2", "0.65")

	want := []any{
		map[string]any{"cpu": "1", "gpu#0": "400", "memory": "1Gi"},
		map[string]any{"cpu": "1", "gpu#1": "700", "memory": "1Gi"},
		map[string]any{"cpu": "1", "gpu#1": "200", "memory": "1Gi"},
	}
	if !reflect.DeepEqual(allocations, want) {
		t.Errorf("allocations in the order the pods were tried (400, 700, 200 milli) = %v, want %v (the 200 milli pod takes GPU 1, whose 300 milli free is less than GPU 0's 600)", allocations, want)
	}
}

func TestRun_NameOrderPutsASharedGPUPodOnAGPUWhoseFreeShareIsExactlyWhatItAsksFor(t *testing.T) {
	allocations := nameOrderAllocationsOnOneNode(t, 2, []gpuPod{{"p700", 1, 700}, {"p300", 1, 300}}, "2", "0.5")

	want := []any{
		map[string]any{"cpu": "1", "gpu#0": "700", "memory": "1Gi"},
		map[string]any{"cpu": "1", "gpu#0": "300", "memory": "1Gi"},
	}
	if !reflect.DeepEqual(allocations, want) {
		t.Errorf("allocations in the order the pods were tried (700, then 300 milli) = %v, want %v (the 300 milli pod takes GPU 0, whose 300 milli free is exactly what it asks for, not the idle GPU 1)", allocations, want)
	}
}

func TestRun_NameOrderPutsAPodAskingForSeveralGPUsOnGPUsNobodyUses(t *testing.T) {
	allocations := nameOrderAllocationsOnOneNode(t, 3, []gpuPod{{"p300", 1, 300}, {"pair", 2, 600}}, "1", "0.5")

	want := []any{
		map[string]any{"cpu": "1", "gpu#0": "300", "memory": "1Gi"},
		map[string]any{"cpu": "1", "gpu#1": "600", "gpu#2": "600", "memory": "1Gi"},
	}
	if !reflect.DeepEqual(allocations, want) {
		t.Errorf("allocations in the order the pods were tried (300 milli of one GPU, then 600 milli of two) = %v, want %v (the second pod takes the two GPUs nobody uses, not GPU 0 with 700 milli free)", allocations, want)
	}
}

func originalFiles(t *testing.T, scheduler string) (log, snapshot string) {
	t.Helper()
	dir, err := filepath.Abs(filepath.Join("testdata", "original", strings.TrimPrefix(scheduler, "alibaba-")))
	if err != nil {
		t.Fatalf("failed to make the testdata path absolute: %v", err)
	}
	return filepath.Join(dir, "log.txt"), filepath.Join(dir, "pod-snapshot.yaml")
}

const originalCommit = "8f3d6417353c5083c6d56617f255fadd8dc306bc"

func convertSmall(t *testing.T, outDir string, extraArgs ...string) (int, string) {
	t.Helper()
	return convertSmallOf(t, "fgd", outDir, extraArgs...)
}

func convertSmallOf(t *testing.T, scheduler, outDir string, extraArgs ...string) (int, string) {
	t.Helper()
	nodesPath, podsPath := smallInput(t)
	logPath, snapshotPath := originalFiles(t, scheduler)
	var stdout, stderr bytes.Buffer
	args := append([]string{
		"convert", "--nodes=" + nodesPath, "--pods=" + podsPath,
		"--log=" + logPath, "--snapshot=" + snapshotPath,
		"--scheduler=" + scheduler, "--original-commit=" + originalCommit, "--out=" + outDir,
	}, extraArgs...)
	code := run(args, &stdout, &stderr, nil, fakeCommit, nil, nil)
	return code, stderr.String()
}

func readJSONL(t *testing.T, path string) []map[string]any {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("failed to read %s: %v", path, err)
	}
	var out []map[string]any
	for _, raw := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(raw), &m); err != nil {
			t.Fatalf("failed to decode a line of %s: %v", path, err)
		}
		out = append(out, m)
	}
	return out
}

func TestConvert_WritesARecordWhoseHeaderNamesTheOriginalSimulatorTheInputAndTheSettings(t *testing.T) {
	out := t.TempDir()

	code, stderr := convertSmall(t, out)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	lines := readJSONL(t, filepath.Join(out, "original-simulator-fgd.jsonl"))
	header := lines[0]
	wantInput := map[string]any{
		"id":   "openb_pod_list_small",
		"seed": "42",
		"params": map[string]any{
			"environment":               "original-simulator",
			"inflation":                 "1.3",
			"delta":                     "1s",
			"original_simulator_commit": originalCommit,
		},
	}
	if got := header["input"]; !reflect.DeepEqual(got, wantInput) {
		t.Errorf("header input = %v, want %v", got, wantInput)
	}
	if got := nested(header, "scheduler", "profile"); got != "FGD" {
		t.Errorf("scheduler profile = %v, want FGD", got)
	}
	if got := nested(header, "execution", "caller_commit"); got != "fake-reference-commit" {
		t.Errorf("caller commit = %v, want the reference commit", got)
	}
	if got := nested(header, "scenario_id"); got != "scenario-fgd-sim-crosscheck-fgd" {
		t.Errorf("scenario id = %v, want the one the evaluator's record has", got)
	}
	if len(lines) < 2 || lines[1]["operation"] != "register_node" {
		t.Errorf("the line after the header = %v, want a register_node", lines[1])
	}
}

func TestConvert_WritesANameOrderRecordWhoseHeaderNamesTheSchedulerTheEvaluatorsRecordHas(t *testing.T) {
	out := t.TempDir()

	code, stderr := convertSmallOf(t, "alibaba-name-order", out)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	header := readJSONL(t, filepath.Join(out, "original-simulator-alibaba-name-order.jsonl"))[0]
	if got := nested(header, "scheduler", "profile"); got != "NameOrder" {
		t.Errorf("scheduler profile = %v, want NameOrder", got)
	}
	if got := nested(header, "scenario_id"); got != "scenario-fgd-sim-crosscheck-alibaba-name-order" {
		t.Errorf("scenario id = %v, want the one the evaluator's record has", got)
	}
}

func TestConvert_WritesARecordWhoseHeaderNamesTheSchedulerTheEvaluatorsRecordHasForTheSchedulersThatBreakTiesAtRandom(t *testing.T) {
	for _, c := range []struct{ scheduler, profile string }{
		{"fgd-random-tie-break", "FGDRandomTieBreak"},
		{"alibaba-random", "Random"},
		{"bestfit-random-tie-break", "BestFitRandomTieBreak"},
		{"dotprod-random-tie-break", "DotProdRandomTieBreak"},
		{"gpupacking-random-tie-break", "GpuPackingRandomTieBreak"},
		{"gpuclustering-random-tie-break", "GpuClusteringRandomTieBreak"},
	} {
		t.Run(c.scheduler, func(t *testing.T) {
			out := t.TempDir()

			code, stderr := convertSmallOf(t, c.scheduler, out)

			if code != 0 {
				t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
			}
			header := readJSONL(t, filepath.Join(out, "original-simulator-"+c.scheduler+".jsonl"))[0]
			if got := nested(header, "scheduler", "profile"); got != c.profile {
				t.Errorf("scheduler profile = %v, want %s", got, c.profile)
			}
			if got := nested(header, "scenario_id"); got != "scenario-fgd-sim-crosscheck-"+c.scheduler {
				t.Errorf("scenario id = %v, want the one the evaluator's record has", got)
			}
		})
	}
}

func TestConvert_RefusesALogTheRebuiltInputDoesNotMatch(t *testing.T) {
	code, stderr := convertSmall(t, t.TempDir(), "--seed=1")

	if code != 1 || !strings.Contains(stderr, "rebuilt") {
		t.Errorf("exit code = %d, stderr = %q, want 1 and a message that the input was not rebuilt the way the simulator was run", code, stderr)
	}
}

func TestConvert_RefusesAnUnknownSchedulerAndAMissingLog(t *testing.T) {
	if code, _ := convertSmall(t, t.TempDir(), "--scheduler=nonexistent"); code != 2 {
		t.Errorf("exit code for --scheduler=nonexistent = %d, want 2", code)
	}
	if code, _ := convertSmall(t, t.TempDir(), "--log="); code != 2 {
		t.Errorf("exit code for an empty --log = %d, want 2", code)
	}
}

func writeRecord(t *testing.T, dir, name string, run *fakeRun) {
	t.Helper()
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	if err := enc.Encode(run.header); err != nil {
		t.Fatalf("failed to encode the header: %v", err)
	}
	for _, tr := range run.transitions {
		if err := enc.Encode(tr); err != nil {
			t.Fatalf("failed to encode a transition: %v", err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, name), buf.Bytes(), 0o644); err != nil {
		t.Fatalf("failed to write the record: %v", err)
	}
}

func compareDirs(evaluatorDir, originalDir string) (int, string, string) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"compare", "--evaluator-dir=" + evaluatorDir, "--original-dir=" + originalDir}, &stdout, &stderr, nil, nil, nil, nil)
	return code, stdout.String(), stderr.String()
}

func TestCompare_ReportsTheEvaluatorsRecordOfEachSchedulerAsMatchingTheConvertedOriginalOutput(t *testing.T) {
	store, code, stderr := runOnSmallInput(t)
	if code != 0 {
		t.Fatalf("run exit code = %d (stderr: %s)", code, stderr)
	}
	evaluatorDir, originalDir := t.TempDir(), t.TempDir()
	writeRecord(t, evaluatorDir, "evaluator-fgd.jsonl", store.runs[0])
	writeRecord(t, evaluatorDir, "evaluator-alibaba-name-order.jsonl", store.runs[1])
	for _, scheduler := range []string{"fgd", "alibaba-name-order"} {
		if code, stderr := convertSmallOf(t, scheduler, originalDir); code != 0 {
			t.Fatalf("convert %s exit code = %d (stderr: %s)", scheduler, code, stderr)
		}
	}

	code, stdout, stderr := compareDirs(evaluatorDir, originalDir)

	for _, profile := range []string{"FGD", "NameOrder"} {
		var compared, matched int
		line := regexp.MustCompile(profile + `: compared \d+ records, \d+ matched`).FindString(stdout)
		if _, err := fmt.Sscanf(line, profile+": compared %d records, %d matched", &compared, &matched); err != nil {
			t.Fatalf("stdout = %q, want a line \"%s: compared N records, M matched\" (stderr: %s)", stdout, profile, stderr)
		}
		if compared == 0 || compared != matched {
			t.Errorf("%s: compared %d, matched %d, want every record matched\n%s", profile, compared, matched, stdout)
		}
	}
	if code != 0 {
		t.Errorf("exit code = %d, want 0\n%s", code, stdout)
	}
}

func TestCompare_ExitsWithOneAndNamesTheFirstMismatchWhenARecordDiffers(t *testing.T) {
	store, _, _ := runOnSmallInput(t)
	evaluatorDir, originalDir := t.TempDir(), t.TempDir()
	run0 := store.runs[0]
	writeRecord(t, evaluatorDir, "evaluator-fgd.jsonl", run0)
	convertSmall(t, originalDir)
	changed := false
	for _, tr := range run0.transitions {
		if tr["operation"] == "assign_node" && tr["state"] == "assigned_node" && !changed {
			tr["after"] = "0000-openb-node-9999"
			changed = true
		}
	}
	writeRecord(t, evaluatorDir, "evaluator-fgd.jsonl", run0)

	code, stdout, _ := compareDirs(evaluatorDir, originalDir)

	if code != 1 || !strings.Contains(stdout, "FGD: first mismatch: task 0: node") || !strings.Contains(stdout, "0000-openb-node-9999") {
		t.Errorf("exit code = %d, stdout = %q, want 1 and the first mismatch naming task 0's node", code, stdout)
	}
}

func TestCompare_FailsWhenARecordHasNoCounterpartOfTheSameScheduler(t *testing.T) {
	store, _, _ := runOnSmallInput(t)
	evaluatorDir := t.TempDir()
	writeRecord(t, evaluatorDir, "evaluator-fgd.jsonl", store.runs[0])

	otherDir := t.TempDir()
	other := *store.runs[0]
	other.header = map[string]any{
		"evaluation_id": "other", "scheduler": map[string]any{"kind": "kube-scheduler", "profile": "OtherScheduler"},
	}
	writeRecord(t, otherDir, "other.jsonl", &other)

	code, _, stderr := compareDirs(evaluatorDir, otherDir)

	if code != 1 || !strings.Contains(stderr, "FGD") {
		t.Errorf("exit code = %d, stderr = %q, want 1 and a message naming FGD as unpaired", code, stderr)
	}
}

func TestCompare_FailsWhenADirectoryHasNoRecordsInsteadOfReportingEverythingMatched(t *testing.T) {
	store, _, _ := runOnSmallInput(t)
	withRecord := t.TempDir()
	writeRecord(t, withRecord, "evaluator-fgd.jsonl", store.runs[0])
	empty := t.TempDir()
	missing := filepath.Join(t.TempDir(), "no-such-dir")

	for name, dirs := range map[string][2]string{
		"both empty":            {empty, empty},
		"original empty":        {withRecord, empty},
		"evaluator dir missing": {missing, withRecord},
	} {
		code, stdout, stderr := compareDirs(dirs[0], dirs[1])

		if code == 0 || stdout != "" {
			t.Errorf("%s: exit code = %d, stdout = %q, want a failure that compared nothing", name, code, stdout)
		}
		if !strings.Contains(stderr, "compare:") {
			t.Errorf("%s: stderr = %q, want a message", name, stderr)
		}
	}
}

func TestConvert_RefusesAMissingSnapshot(t *testing.T) {
	if code, stderr := convertSmall(t, t.TempDir(), "--snapshot="); code != 2 || !strings.Contains(stderr, "--snapshot") {
		t.Errorf("exit code = %d, stderr = %q, want 2 naming --snapshot", code, stderr)
	}
}

func TestConvert_NamesTheConvertSubcommandWhenThePodsFileIsNotTheOpenbTrace(t *testing.T) {
	notOpenb := writeFile(t, "other_pods.yaml", "")

	code, stderr := convertSmall(t, t.TempDir(), "--pods="+notOpenb)

	if code != 2 || !strings.HasPrefix(stderr, "convert: --pods file name") {
		t.Errorf("exit code = %d, stderr = %q, want 2 and a message starting with \"convert: --pods file name\"", code, stderr)
	}
}

func TestRun_RunCarriesEachPodsNameAsTheGroupOfItsTaskInTheOrderTheOriginalTriedThePods(t *testing.T) {
	store, code, stderr := runOnSmallInput(t)
	if code != 0 {
		t.Fatalf("exit code = %d (stderr: %s)", code, stderr)
	}

	var groups []string
	for _, tr := range store.runs[0].transitions {
		if tr["operation"] == "create_task" && tr["state"] == "instance_status" {
			groups = append(groups, nested(tr, "task_immutable", "group").(string))
		}
	}

	want := []string{"openb-pod-0025", "openb-pod-0004", "openb-pod-0022", "openb-pod-0000"}
	if len(groups) < len(want) || !reflect.DeepEqual(groups[:len(want)], want) {
		t.Errorf("groups of the first tasks = %v, want %v (the pods the original simulator tried first)", groups, want)
	}
}
