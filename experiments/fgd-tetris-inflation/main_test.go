package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator/cmd/evaluator"
)

const runTestNodesCSV = "sn,cpu_milli,memory_mib,gpu,model\n" +
	"openb-node-0000,32000,262144,8,V100M16\n"

const runTestPodsFile = "openb_pod_list_test.csv"

const runTestPodsCSV = "name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time\n" +
	"openb-pod-0000,1000,1024,1,500,,LS,Running,0,1000,0\n" +
	"openb-pod-0001,1000,1024,1,500,,LS,Running,30,1030,30\n"

func writeTempCSV(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("failed to write %s: %v", path, err)
	}
	return path
}

type fakeRecordStore struct {
	mu   sync.Mutex
	runs []*fakeRun
}

type fakeRun struct {
	scenarioID      string
	header          map[string]any
	transitionLines int
	transitions     []map[string]any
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
	w.run.transitionLines++
	w.run.transitions = append(w.run.transitions, m)
	return nil
}

func (w *fakeRecordWriter) Close() error { return nil }

func schedulerProfile(r *fakeRun) string {
	sched, _ := r.header["scheduler"].(map[string]any)
	profile, _ := sched["profile"].(string)
	return profile
}

func fakeCommit() (string, error) { return "fake-reference-commit", nil }

func TestRun_RunsFGDAndTetrisWithTheInflationSettingsInTheHeader(t *testing.T) {
	nodesPath := writeTempCSV(t, "nodes.csv", runTestNodesCSV)
	podsPath := writeTempCSV(t, runTestPodsFile, runTestPodsCSV)
	store := &fakeRecordStore{}

	var stderr bytes.Buffer
	code := run([]string{"--nodes=" + nodesPath, "--pods=" + podsPath}, &stderr, store.factory, fakeCommit)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}

	if len(store.runs) != 2 {
		t.Fatalf("run count = %d, want 2 (FGD and Tetris)", len(store.runs))
	}
	wantInput := map[string]any{
		"id":   "openb_pod_list_test",
		"seed": "42",
		"params": map[string]any{
			"inflation":      "1.3",
			"interval":       "100µs",
			"duration_scale": "1",
		},
	}
	profiles := []string{schedulerProfile(store.runs[0]), schedulerProfile(store.runs[1])}
	if !reflect.DeepEqual(profiles, []string{"FGD", "Tetris"}) {
		t.Errorf("scheduler profiles = %v, want [FGD Tetris] in that order", profiles)
	}
	for _, r := range store.runs {
		if !reflect.DeepEqual(r.header["input"], wantInput) {
			t.Errorf("header input = %v, want %v", r.header["input"], wantInput)
		}
	}
}

func TestRun_ScenarioIDDiffersByInflationAndHasNoDot(t *testing.T) {
	scenarioIDFor := func(inflation string) string {
		store := &fakeRecordStore{}
		var stderr bytes.Buffer
		code := run([]string{
			"--nodes=" + writeTempCSV(t, "nodes.csv", runTestNodesCSV),
			"--pods=" + writeTempCSV(t, runTestPodsFile, runTestPodsCSV),
			"--inflation=" + inflation,
			"--schedulers=tetris",
		}, &stderr, store.factory, fakeCommit)
		if code != 0 || len(store.runs) != 1 {
			t.Fatalf("inflation %s: exit code = %d, runs = %d, want 0 and 1 (stderr: %s)", inflation, code, len(store.runs), stderr.String())
		}
		return store.runs[0].scenarioID
	}

	a, b := scenarioIDFor("1.2"), scenarioIDFor("1.3")

	if a == b {
		t.Errorf("scenarioID for inflation 1.2 and 1.3 are both %q, want different ids", a)
	}
	for _, id := range []string{a, b} {
		if strings.Contains(id, ".") {
			t.Errorf("scenarioID = %q, must not contain a dot", id)
		}
	}
}

func TestRun_RefusesWithoutRunningWhenAFlagValueCannotMakeAnInflatedInput(t *testing.T) {
	cases := []struct {
		name string
		flag string
	}{
		{"inflation が 0", "--inflation=0"},
		{"inflation が負", "--inflation=-1"},
		{"inflation が NaN", "--inflation=NaN"},
		{"inflation が +Inf", "--inflation=+Inf"},
		{"inflation が -Inf", "--inflation=-Inf"},
		{"duration-scale が 0", "--duration-scale=0"},
		{"duration-scale が負", "--duration-scale=-1"},
		{"duration-scale が NaN", "--duration-scale=NaN"},
		{"duration-scale が +Inf", "--duration-scale=+Inf"},
		{"interval が 0", "--interval=0s"},
		{"interval が負", "--interval=-1ms"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			nodesPath := writeTempCSV(t, "nodes.csv", runTestNodesCSV)
			podsPath := writeTempCSV(t, runTestPodsFile, runTestPodsCSV)
			store := &fakeRecordStore{}

			var stderr bytes.Buffer
			code := run([]string{"--nodes=" + nodesPath, "--pods=" + podsPath, tc.flag}, &stderr, store.factory, fakeCommit)

			if code != 2 {
				t.Errorf("exit code = %d, want 2 (stderr: %s)", code, stderr.String())
			}
			if len(store.runs) != 0 {
				t.Errorf("run count = %d, want 0", len(store.runs))
			}
		})
	}
}

func TestRun_RefusesWithoutRunningAndSaysHowToFixItWhenTheLastPodIsSubmittedNoEarlierThanTheShortestPodFinishes(t *testing.T) {
	nodesPath := writeTempCSV(t, "nodes.csv", runTestNodesCSV)
	podsPath := writeTempCSV(t, runTestPodsFile, runTestPodsCSV)
	store := &fakeRecordStore{}

	var stderr bytes.Buffer
	code := run([]string{"--nodes=" + nodesPath, "--pods=" + podsPath, "--interval=100s"}, &stderr, store.factory, fakeCommit)

	if code != 2 {
		t.Errorf("exit code = %d, want 2 (stderr: %s)", code, stderr.String())
	}
	if len(store.runs) != 0 {
		t.Errorf("run count = %d, want 0", len(store.runs))
	}
	for _, want := range []string{"20 pods", "shortest execution duration 16m40s", "--interval below", "--duration-scale above"} {
		if !strings.Contains(stderr.String(), want) {
			t.Errorf("stderr = %q, want it to contain %q", stderr.String(), want)
		}
	}
}
func TestRun_RefusesWhenPodsFileDoesNotStartWithTraceName(t *testing.T) {
	nodesPath := writeTempCSV(t, "nodes.csv", runTestNodesCSV)
	podsPath := writeTempCSV(t, "pods.csv", runTestPodsCSV)
	store := &fakeRecordStore{}

	var stderr bytes.Buffer
	code := run([]string{"--nodes=" + nodesPath, "--pods=" + podsPath}, &stderr, store.factory, fakeCommit)

	if code != 2 {
		t.Errorf("exit code = %d, want 2 (stderr: %s)", code, stderr.String())
	}
	if len(store.runs) != 0 {
		t.Errorf("run count = %d, want 0", len(store.runs))
	}
}

func TestRun_NoPodIsLeftPendingOrRunningAtTheEndOfEitherRecord(t *testing.T) {
	nodesPath := writeTempCSV(t, "nodes.csv", runTestNodesCSV)
	podsPath := writeTempCSV(t, runTestPodsFile, runTestPodsCSV)
	store := &fakeRecordStore{}

	var stderr bytes.Buffer
	code := run([]string{"--nodes=" + nodesPath, "--pods=" + podsPath}, &stderr, store.factory, fakeCommit)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}

	for _, r := range store.runs {
		lastStatus := map[string]any{}
		for _, tr := range r.transitions {
			if tr["state"] == "instance_status" {
				lastStatus[tr["component_id"].(string)] = tr["after"]
			}
		}
		if len(lastStatus) != 20 {
			t.Errorf("%s: pods with a status = %d, want 20 (8 GPUs x 1000 x 1.3 = 10400, filled by 500-milli pods up to 10000)", schedulerProfile(r), len(lastStatus))
		}
		for id, status := range lastStatus {
			if status != "completed" {
				t.Errorf("%s: pod %s ends as %v, want completed", schedulerProfile(r), id, status)
			}
		}
	}
}

func TestRun_ExternalFlagRefusesASchedulerExternalModeCannotRunBeforeRunningAnything(t *testing.T) {
	store := &fakeRecordStore{}

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + writeTempCSV(t, "nodes.csv", runTestNodesCSV),
		"--pods=" + writeTempCSV(t, runTestPodsFile, runTestPodsCSV),
		"--external", "--schedulers=tetris",
	}, &stderr, store.factory, fakeCommit)

	if code == 0 {
		t.Errorf("exit code = 0, want nonzero")
	}
	if !strings.Contains(stderr.String(), "cannot run these schedulers") || !strings.Contains(stderr.String(), ": tetris") {
		t.Errorf("stderr = %q, want a refusal that names tetris", stderr.String())
	}
	if len(store.runs) != 0 {
		t.Errorf("run count = %d, want 0", len(store.runs))
	}
}

func TestRun_ScenarioIDIsTheInflationWithItsDotWrittenAsP(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer

	code := run([]string{
		"--nodes=" + writeTempCSV(t, "nodes.csv", runTestNodesCSV),
		"--pods=" + writeTempCSV(t, runTestPodsFile, runTestPodsCSV),
		"--inflation=1.3",
		"--schedulers=tetris",
	}, &stderr, store.factory, fakeCommit)

	if code != 0 || len(store.runs) != 1 {
		t.Fatalf("exit code = %d, runs = %d, want 0 and 1 (stderr: %s)", code, len(store.runs), stderr.String())
	}
	if got, want := store.runs[0].scenarioID, "scenario-fgd-tetris-inflation-1p3-tetris"; got != want {
		t.Errorf("scenarioID = %q, want %q", got, want)
	}
}

func TestRun_TellsThatOnlyTheOpenbTraceIsSupportedWhenPodsFileDoesNotStartWithTraceName(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer

	code := run([]string{
		"--nodes=" + writeTempCSV(t, "nodes.csv", runTestNodesCSV),
		"--pods=" + writeTempCSV(t, "pods.csv", runTestPodsCSV),
	}, &stderr, store.factory, fakeCommit)

	if code != 2 {
		t.Errorf("exit code = %d, want 2", code)
	}
	if len(store.runs) != 0 {
		t.Errorf("run count = %d, want 0", len(store.runs))
	}
	want := "run: --pods file name \"pods\" does not start with the openb trace name; this command only supports the openb trace\n"
	if stderr.String() != want {
		t.Errorf("stderr = %q, want %q", stderr.String(), want)
	}
}

func TestRun_RecordsWhichTasksWereAddedByInflationAsTheJobTheyBelongTo(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer

	code := run([]string{
		"--nodes=" + writeTempCSV(t, "nodes.csv", runTestNodesCSV),
		"--pods=" + writeTempCSV(t, runTestPodsFile, runTestPodsCSV),
		"--schedulers=fgd",
	}, &stderr, store.factory, fakeCommit)

	if code != 0 || len(store.runs) != 1 {
		t.Fatalf("exit code = %d, runs = %d, want 0 and 1 (stderr: %s)", code, len(store.runs), stderr.String())
	}
	created, added := 0, 0
	for _, tr := range store.runs[0].transitions {
		if tr["operation"] != "create_task" || tr["state"] != "instance_status" {
			continue
		}
		created++
		immutable, _ := tr["task_immutable"].(map[string]any)
		if immutable["job_id"] == string(alibaba.AddedJobUID) {
			added++
		}
	}
	if created <= 2 || added != created-2 {
		t.Errorf("tasks created = %d, in the added job = %d, want every task but the 2 pods of the input in it (the input has 2 pods and inflation 1.3 adds more)", created, added)
	}
}

func TestRun_AddedTasksAskForTheSameRequestDetailAsThePodsTheyCopy(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer

	code := run([]string{
		"--nodes=" + writeTempCSV(t, "nodes.csv", runTestNodesCSV),
		"--pods=" + writeTempCSV(t, runTestPodsFile, runTestPodsCSV),
		"--schedulers=fgd,tetris",
	}, &stderr, store.factory, fakeCommit)

	if code != 0 || len(store.runs) != 2 {
		t.Fatalf("exit code = %d, runs = %d, want 0 and 2 (stderr: %s)", code, len(store.runs), stderr.String())
	}
	want := map[string]any{"gpu": map[string]any{"shares": []any{"500"}}}
	for _, r := range store.runs {
		for _, tr := range r.transitions {
			if tr["operation"] != "create_task" || tr["state"] != "instance_status" {
				continue
			}
			immutable, _ := tr["task_immutable"].(map[string]any)
			if !reflect.DeepEqual(immutable["request_detail"], want) {
				t.Errorf("%s: request_detail = %v, want %v for every task, copies included (Tetris keys on it)", schedulerProfile(r), immutable["request_detail"], want)
				return
			}
		}
	}
}
