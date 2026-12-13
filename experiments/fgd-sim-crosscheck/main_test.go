package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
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
	code := run(args, &stdout, &stderr, store.factory, fakeCommit)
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

func TestRun_RunWritesOneFGDRecordWhoseHeaderNamesTheEnvironmentTheInputAndTheSettings(t *testing.T) {
	store, code, stderr := runOnSmallInput(t)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	if len(store.runs) != 1 {
		t.Fatalf("run count = %d, want 1 (FGD)", len(store.runs))
	}
	header := store.runs[0].header
	wantInput := map[string]any{
		"id":   "openb_pod_list_small",
		"seed": "42",
		"params": map[string]any{
			"environment": "evaluator",
			"inflation":   "1.3",
			"delta":       "1s",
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
}

func TestRun_RunRejectsEveryPodNoNodeCanHoldAndLeavesNoInstancePending(t *testing.T) {
	store, code, stderr := runOnSmallInput(t)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	if len(store.runs) != 1 {
		t.Fatalf("run count = %d, want 1", len(store.runs))
	}

	rejected := 0
	lastStatus := map[string]any{}
	for _, tr := range store.runs[0].transitions {
		if tr["state"] != "instance_status" {
			continue
		}
		lastStatus[tr["component_id"].(string)] = tr["after"]
		if tr["operation"] == "reject" {
			rejected++
		}
	}
	if rejected == 0 {
		t.Error("no instance was rejected, want the pods no node can hold (the input has pods only one node model can hold) to be")
	}
	if len(lastStatus) != 43 {
		t.Errorf("instances = %d, want 43 (the 28 pods and the 15 added)", len(lastStatus))
	}
	for instance, status := range lastStatus {
		if status != "running" && status != "rejected" {
			t.Errorf("instance %s ends %v, want running or rejected", instance, status)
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

	code := run([]string{"run", "--nodes=" + nodesPath, "--pods=" + copied}, &stdout, &stderr, store.factory, fakeCommit)

	if code != 2 || len(store.runs) != 0 {
		t.Errorf("exit code = %d, run count = %d, want 2 and 0 (stderr: %s)", code, len(store.runs), stderr.String())
	}
}

func TestRun_RefusesAnUnknownEntry(t *testing.T) {
	var stdout, stderr bytes.Buffer

	for _, args := range [][]string{nil, {"nonexistent"}} {
		if code := run(args, &stdout, &stderr, nil, nil); code != 2 {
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
	var nodes strings.Builder
	for i := 0; i < 250; i++ {
		nodes.WriteString(fmt.Sprintf("apiVersion: v1\nkind: Node\nmetadata:\n  name: n%03d\nstatus:\n  capacity:\n    alibabacloud.com/gpu-count: '1'\n    cpu: 8000m\n    memory: 8192Mi\n    pods: '110'\n---\n", i))
	}
	pod := "apiVersion: v1\nkind: Pod\nmetadata:\n  name: gpu\n  annotations:\n    alibabacloud.com/gpu-count: '1'\n    alibabacloud.com/gpu-milli: '1000'\nspec:\n  containers:\n  - name: main\n    resources:\n      requests:\n        cpu: 1000m\n        memory: 1024Mi\n"
	store := &fakeRecordStore{}
	var stdout, stderr bytes.Buffer

	code := run([]string{
		"run", "--nodes=" + writeFile(t, "openb_nodes.yaml", nodes.String()), "--pods=" + writeFile(t, "openb_pods.yaml", pod),
		"--seed=5", "--inflation=0.02",
	}, &stdout, &stderr, store.factory, fakeCommit)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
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
}
