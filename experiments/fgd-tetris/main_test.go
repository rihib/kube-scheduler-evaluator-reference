package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator/cmd/evaluator"
)

// 記録の header の scheduler.profile に入る、スケジューラの説明（集計がスケジューラを
// 区別する鍵）。
const (
	fgdSchedulerProfile    = "FGD"
	tetrisSchedulerProfile = "Tetris"
)

// 記録の scenarioID は、ρごとに違う値になり、小数点を含まない（definition.NewScenario
// が要求する ^[a-zA-Z][a-zA-Z0-9-]*$ を満たすため）。
func TestRun_ScenarioIDDiffersByRhoAndHasNoDot(t *testing.T) {
	scenarioIDFor := func(rho string) string {
		store := &fakeRecordStore{}
		var stderr bytes.Buffer
		code := run([]string{
			"--nodes=" + writeTempCSV(t, "nodes.csv", runTestNodesCSV),
			"--pods=" + writeTempCSV(t, runTestPodsFile, runTestPodsCSV),
			"--shrink=1.0",
			"--rho=" + rho,
			"--schedulers=tetris",
		}, &stderr, store.factory, func() (string, error) { return "fake-reference-commit", nil })
		if code != 0 || len(store.runs) != 1 {
			t.Fatalf("rho %s: exit code = %d, runs = %d, want 0 and 1 (stderr: %s)", rho, code, len(store.runs), stderr.String())
		}
		return store.runs[0].scenarioID
	}

	a, b := scenarioIDFor("0.02"), scenarioIDFor("0.03")

	if a == b {
		t.Errorf("scenarioID for rho 0.02 and 0.03 are both %q, want different ids", a)
	}
	for _, id := range []string{a, b} {
		if strings.Contains(id, ".") {
			t.Errorf("scenarioID = %q, must not contain a dot", id)
		}
	}
}

// このコマンドが作る入力の版は、GPU のあるノードだけのクラスタ
// （units/U02.md の「GPU のあるノードの一覧（1213台）」）なので、テストの
// ノードも GPU を持つ行にする。
const runTestNodesCSV = "sn,cpu_milli,memory_mib,gpu,model\n" +
	"openb-node-0000,32000,262144,8,V100M16\n"

// pods CSV のファイル名（".csv" を除く）が記録の入力の識別子になり、traceName
// ("openb") で始まる必要があるため、pods.csv ではなく openb_pod_list_test.csv と
// いう名前にする。
const runTestPodsFile = "openb_pod_list_test.csv"

const runTestPodsCSV = "name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time\n" +
	"openb-pod-0000,1000,1024,0,0,,LS,Running,0,1000,0\n" +
	"openb-pod-0001,1000,1024,0,0,,LS,Running,30,1030,30\n"

func writeTempCSV(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("failed to write %s: %v", path, err)
	}
	return path
}

// fakeRecordStore stands in for where runs' records are written
// (experiment1-pilot's units/U03.md: "記録の書き出し先と reference のコミットに Fake を渡す")。
// It keeps each run's header (its first WriteLine call) as parsed JSON and
// counts the transitions written after it.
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

// schedulerProfile is the scheduler.profile of r's header.
func schedulerProfile(r *fakeRun) string {
	sched, _ := r.header["scheduler"].(map[string]any)
	profile, _ := sched["profile"].(string)
	return profile
}

// runsByProfile groups store's runs by their header's scheduler.profile, failing the
// test if any run's header carries no scheduler.profile at all.
func runsByProfile(t *testing.T, runs []*fakeRun) map[string][]*fakeRun {
	t.Helper()
	byProfile := map[string][]*fakeRun{}
	for _, r := range runs {
		sched, _ := r.header["scheduler"].(map[string]any)
		if sched == nil {
			t.Fatalf("header is missing scheduler: %v", r.header)
		}
		profile, _ := sched["profile"].(string)
		if profile == "" {
			t.Fatalf("header.scheduler has no profile: %v", sched)
		}
		byProfile[profile] = append(byProfile[profile], r)
	}
	return byProfile
}

// run(--iterations=3) は、スケジューラ（FGD と Tetris の2本）ごとに反復の回数だけ
// 記録の実行ができ、どの実行の1行目にも、動かしたスケジューラを指す
// scheduler.profile が正しく入り、どの実行も遷移を1件以上記録する。
// scheduler.profile は、集計（aggregate/aggregate.py の _diffs_for_group と
// build_rho_sections）がスケジューラを区別する鍵なので、書き違えると落ちずに誤った集
// 計になる。
func TestRun_WritesOneRunPerIterationPerScheduler(t *testing.T) {
	nodesPath := writeTempCSV(t, "nodes.csv", runTestNodesCSV)
	podsPath := writeTempCSV(t, runTestPodsFile, runTestPodsCSV)
	store := &fakeRecordStore{}

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
		"--seed=1",
		"--shrink=1.0",
		"--rho=0.03",
		"--iterations=3",
	}, &stderr, store.factory, func() (string, error) { return "fake-reference-commit", nil })
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}

	if len(store.runs) != 6 {
		t.Fatalf("run count = %d, want 6 (3 iterations x 2 schedulers)", len(store.runs))
	}
	byProfile := runsByProfile(t, store.runs)
	for _, profile := range []string{fgdSchedulerProfile, tetrisSchedulerProfile} {
		if len(byProfile[profile]) != 3 {
			t.Errorf("run count for profile %q = %d, want 3", profile, len(byProfile[profile]))
		}
	}

	for _, r := range store.runs {
		if r.transitionLines == 0 {
			t.Errorf("run with header %v recorded no transitions", r.header)
		}
	}
}

// 記録の1行目は、実験が決めた key-value（ρ・縮める割合）、入力の識別子、乱数シード、
// reference の commit、evaluator の版を持ち、トレースの名前や ρ のような固定の項目は
// 持たない。FGD と Tetris の2本は、スケジューラの説明のほかは同じ入力・同じ設定・同じ
// 環境の値を持つので、実験者は違いがスケジューラだけだと記録から確かめられる。
func TestRun_HeaderTellsInputSettingsAndEnvironmentAndOnlyTheSchedulerDiffers(t *testing.T) {
	nodesPath := writeTempCSV(t, "nodes.csv", runTestNodesCSV)
	podsPath := writeTempCSV(t, runTestPodsFile, runTestPodsCSV)
	store := &fakeRecordStore{}

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
		"--seed=1",
		"--shrink=1.0",
		"--rho=0.03",
	}, &stderr, store.factory, func() (string, error) { return "fake-reference-commit", nil })
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}

	if len(store.runs) != 2 {
		t.Fatalf("run count = %d, want 2", len(store.runs))
	}
	wantInput := map[string]any{
		"id":     strings.TrimSuffix(runTestPodsFile, ".csv"),
		"seed":   "1",
		"params": map[string]any{"rho": "0.03", "shrink": "1"},
	}
	first := store.runs[0].header
	if !reflect.DeepEqual(first["input"], wantInput) {
		t.Errorf("header input = %v, want %v", first["input"], wantInput)
	}
	execution, _ := first["execution"].(map[string]any)
	if got := execution["caller_commit"]; got != "fake-reference-commit" {
		t.Errorf("execution.caller_commit = %v, want fake-reference-commit", got)
	}
	if got, _ := execution["evaluator_version"].(string); !regexp.MustCompile(`^([0-9a-f]{12}|v[0-9]+\.[0-9]+\.[0-9]+\S*)$`).MatchString(got) {
		t.Errorf("execution.evaluator_version = %q, want the 12-character commit or the tag name the evaluator is pinned at", got)
	}
	if got, _ := execution["hardware"].(string); got == "" {
		t.Errorf("execution.hardware is empty, want the machine's description")
	}
	for _, key := range []string{"trace_name", "trace_version", "input_seed", "rho", "reference_commit"} {
		if _, ok := first["input"].(map[string]any)[key]; ok {
			t.Errorf("input.%s is in the header, but no field of the input is fixed", key)
		}
	}
	second := store.runs[1].header
	for _, section := range []string{"input", "execution"} {
		if !reflect.DeepEqual(first[section], second[section]) {
			t.Errorf("header %s differs between the two schedulers' records: %v and %v", section, first[section], second[section])
		}
	}
	if schedulerProfile(store.runs[0]) == schedulerProfile(store.runs[1]) {
		t.Errorf("both records name the scheduler %q, want FGD and Tetris", schedulerProfile(store.runs[0]))
	}
}

// GPU を要求する Pod を含む入力を FGD で流すと（units/U05.md）、すべての Pod が
// 完了し（instance_status が "completed" になる遷移が、Pod の数だけ記録される）、
// FGD の plugin（scenarios/fgd の GPUShare/FGDScore）がその Pod に GPU の番号を割り
// 当てる（allocated_resource の state_key が "gpu#" で始まる遷移が記録される）。
func TestRun_FGDPlacesGPUPodAndCompletesIt(t *testing.T) {
	nodesPath := writeTempCSV(t, "nodes.csv", "sn,cpu_milli,memory_mib,gpu,model\n"+
		"openb-node-0000,32000,262144,2,V100M16\n")
	podsPath := writeTempCSV(t, runTestPodsFile, "name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time\n"+
		"openb-pod-gpu,1000,1024,1,300,,LS,Running,0,1000,0\n"+
		"openb-pod-cpu,1000,1024,0,0,,LS,Running,30,1030,30\n")
	store := &fakeRecordStore{}

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
		"--seed=1",
		"--shrink=1.0",
		"--rho=0.03",
		"--iterations=1",
	}, &stderr, store.factory, func() (string, error) { return "fake-reference-commit", nil })
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	if len(store.runs) != 2 {
		t.Fatalf("run count = %d, want 2 (FGD and Tetris)", len(store.runs))
	}
	fgd := runForProfile(t, store.runs, fgdSchedulerProfile)

	var completed, gpuAllocated bool
	for _, tr := range fgd.transitions {
		if tr["operation"] == "complete" && tr["state"] == "instance_status" && tr["after"] == "completed" {
			completed = true
		}
		if tr["state"] == "allocated_resource" {
			if after, ok := tr["after"].(map[string]any); ok {
				for key := range after {
					if strings.HasPrefix(key, "gpu#") {
						gpuAllocated = true
					}
				}
			}
		}
	}
	if !completed {
		t.Errorf("no transition recorded the GPU pod completing (operation=complete, state=instance_status, after=completed): %+v", fgd.transitions)
	}
	if !gpuAllocated {
		t.Errorf("no allocated_resource transition's after map has a \"gpu-\" key: FGD's plugin did not assign the pod a GPU index: %+v", fgd.transitions)
	}
}

// runForProfile returns the one run in runs whose header names profile (units/U06.md:
// every run now also has a counterpart from the other scheduler, so a scheduler-
// specific assertion must not assume store.runs[0] is the one it wants).
func runForProfile(t *testing.T, runs []*fakeRun, profile string) *fakeRun {
	t.Helper()
	for _, r := range runs {
		sched, _ := r.header["scheduler"].(map[string]any)
		if p, _ := sched["profile"].(string); p == profile {
			return r
		}
	}
	t.Fatalf("no run has header.scheduler.profile = %q among %d run(s)", profile, len(runs))
	return nil
}

// Tetris のこの本番での実行は、置けるかの規則は共有しつつも乱数を使わない（testing.md
// 「Tetris は決定的なので、配置先のノード名と GPU の番号まで確かめてよい」）ので、
// FGD の同じ入力（TestRun_FGDPlacesGPUPodAndCompletesIt と同じCSV）を Tetris で流す
// と、GPU を要求する Pod が唯一のノード (openb-node-0000) の gpu#0 に（同点の2枚の
// うち番号の小さい方、units/U06.md「何枚目に置くか」）milli=300 で割り当てられ、完了
// する。
func TestRun_TetrisPlacesGPUPodDeterministicallyAndCompletesIt(t *testing.T) {
	nodesPath := writeTempCSV(t, "nodes.csv", "sn,cpu_milli,memory_mib,gpu,model\n"+
		"openb-node-0000,32000,262144,2,V100M16\n")
	podsPath := writeTempCSV(t, runTestPodsFile, "name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time\n"+
		"openb-pod-gpu,1000,1024,1,300,,LS,Running,0,1000,0\n"+
		"openb-pod-cpu,1000,1024,0,0,,LS,Running,30,1030,30\n")
	store := &fakeRecordStore{}

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
		"--seed=1",
		"--shrink=1.0",
		"--rho=0.03",
		"--iterations=1",
	}, &stderr, store.factory, func() (string, error) { return "fake-reference-commit", nil })
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	if len(store.runs) != 2 {
		t.Fatalf("run count = %d, want 2 (FGD and Tetris)", len(store.runs))
	}
	tetris := runForProfile(t, store.runs, tetrisSchedulerProfile)

	var completed bool
	var gotNode, gotMilli string
	for _, tr := range tetris.transitions {
		if tr["operation"] == "complete" && tr["state"] == "instance_status" && tr["after"] == "completed" {
			completed = true
		}
		if tr["state"] == "allocated_resource" {
			if after, ok := tr["after"].(map[string]any); ok {
				if milli, ok := after["gpu#0"].(string); ok {
					gotNode, _ = tr["component_id"].(string)
					gotMilli = milli
				}
			}
		}
	}
	if !completed {
		t.Errorf("no transition recorded the GPU pod completing: %+v", tetris.transitions)
	}
	if gotNode != "openb-node-0000" {
		t.Errorf("gpu#0 was allocated on node %q, want openb-node-0000 (the input's only node)", gotNode)
	}
	if gotMilli != "300" {
		t.Errorf("gpu#0 allocated_resource = %q, want \"300\"", gotMilli)
	}
}

// gpuIndexesUsed collects, from a run's transitions, the set of "gpu#N" keys that
// appear in any allocated_resource transition's after map (round1 レビューの
// correctness Must・test Must: GPU の二重割り当てが無いこと、GPU 共有の経路が
// 通ることを確かめるのに使う).
func gpuIndexesUsed(transitions []map[string]any) map[string]int {
	counts := map[string]int{}
	for _, tr := range transitions {
		if tr["state"] != "allocated_resource" {
			continue
		}
		after, ok := tr["after"].(map[string]any)
		if !ok {
			continue
		}
		for key := range after {
			if strings.HasPrefix(key, "gpu#") {
				counts[key]++
			}
		}
	}
	return counts
}

// 1枚に満たない要求を持つ2つのPodが同じ創建時刻（投入の間隔0）で同時に届くと
// （round1 レビューの correctness Must: kube-scheduler は assume の直後に
// binding を別の goroutine へ投げ、2つ目の Pod の Filter/Reserve が1つ目の Bind
// より先に走りうる）、1つ目の Pod の GPU の割り当てがまだ annotation に見えない
// まま2つ目の Pod を置くことになる。ノードに GPU が2枚あり、どちらの Pod も
// milli=600（2つ合わせると1000を超える）を要求するので、2つの Pod が同じ GPU に
// 二重に割り当てられていないか（どちらも "gpu#0" になっていないか）で、二重割り
// 当てが起きていないことを確かめられる。
func TestRun_FGDDoesNotDoubleAllocateGPUWhenPodsArriveTogether(t *testing.T) {
	nodesPath := writeTempCSV(t, "nodes.csv", "sn,cpu_milli,memory_mib,gpu,model\n"+
		"openb-node-0000,32000,262144,2,V100M16\n")
	podsPath := writeTempCSV(t, runTestPodsFile, "name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time\n"+
		"openb-pod-gpu-a,1000,1024,1,600,,LS,Running,0,1000,0\n"+
		"openb-pod-gpu-b,1000,1024,1,600,,LS,Running,0,1000,0\n"+
		"openb-pod-anchor,1000,1024,0,0,,LS,Running,100,1100,100\n")
	store := &fakeRecordStore{}

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
		"--seed=1",
		"--shrink=1.0",
		"--rho=0.03",
		"--iterations=1",
	}, &stderr, store.factory, func() (string, error) { return "fake-reference-commit", nil })
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	if len(store.runs) != 2 {
		t.Fatalf("run count = %d, want 2 (FGD and Tetris)", len(store.runs))
	}
	fgd := runForProfile(t, store.runs, fgdSchedulerProfile)

	gpuKeys := gpuIndexesUsed(fgd.transitions)
	if len(gpuKeys) != 2 {
		t.Fatalf("GPU keys used = %v, want exactly 2 distinct keys (one per pod, 600+600 milli does not fit on one GPU)", gpuKeys)
	}
	for key, count := range gpuKeys {
		if count != 1 {
			t.Errorf("GPU key %q was allocated %d times, want 1 (both pods landed on it, overcommitting it: 600+600 > 1000)", key, count)
		}
	}
}

// peakGPUMilli replays a run's allocated_resource transitions in the order they were
// recorded (assign_node adds what a Pod took, release gives it back) and reports, for
// each "gpu#N" key, the largest share held on it at any one moment. 1枚の容量
// （1000 milli）を超える値は、同じ GPU を二重に割り当てた証拠になり、1つの Pod の
// 要求を超える値は、その GPU を複数の Pod が同時に使った（相乗りした）証拠になる。
func peakGPUMilli(t *testing.T, transitions []map[string]any) map[string]int64 {
	t.Helper()
	held := map[string]int64{}
	peak := map[string]int64{}
	for _, tr := range transitions {
		if tr["state"] != "allocated_resource" {
			continue
		}
		sign := int64(1)
		resources, ok := tr["after"].(map[string]any)
		if !ok {
			sign = -1
			resources, ok = tr["before"].(map[string]any)
		}
		if !ok {
			continue
		}
		for key, value := range resources {
			if !strings.HasPrefix(key, "gpu#") {
				continue
			}
			raw, ok := value.(string)
			if !ok {
				t.Fatalf("allocated_resource %q = %v (%T), want a string of milli", key, value, value)
			}
			milli, err := strconv.ParseInt(raw, 10, 64)
			if err != nil {
				t.Fatalf("allocated_resource %q = %q, want a string of milli: %v", key, raw, err)
			}
			held[key] += sign * milli
			if held[key] > peak[key] {
				peak[key] = held[key]
			}
		}
	}
	return peak
}

// 同時に届く、1枚に満たない要求の Pod は、同じ物理 GPU に相乗りする（FGD の
// "GPU share" そのものの振る舞い。round2 レビューの test Must: 2つ目の Pod が
// 1つ目の確定済みの annotation を読み戻して残りの空きを求める経路が、どのテスト
// でも通っていなかった）。
//
// GPU が1枚だけのノードに、milli=400 の Pod を3つ同時に投げる。2つまでなら
// 1枚（1000 milli）に収まり、3つは収まらないので、1枚が同時に抱えた milli の
// 最大（peakGPUMilli）は 800 でなければならない。400 なら2つ目の Pod が置かれて
// おらず（空きの読み戻しが過小）、1200 なら3つとも置かれており（過大に見積もって
// 同じ GPU を二重に割り当てた）、どちらでも落ちる。3つを同じ要求にしてあるのは、
// Pod の到着の順がシードで入れ替わる（--seed が Pod の順序にも効く）ため、順に
// 依らず同じ値になるようにするため。
func TestRun_FGDSharesOneGPUBetweenTwoFractionalPods(t *testing.T) {
	nodesPath := writeTempCSV(t, "nodes.csv", "sn,cpu_milli,memory_mib,gpu,model\n"+
		"openb-node-0000,32000,262144,1,V100M16\n")
	podsPath := writeTempCSV(t, runTestPodsFile, "name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time\n"+
		"openb-pod-gpu-a,1000,1024,1,400,,LS,Running,0,1000,0\n"+
		"openb-pod-gpu-b,1000,1024,1,400,,LS,Running,0,1000,0\n"+
		"openb-pod-gpu-c,1000,1024,1,400,,LS,Running,0,1000,0\n"+
		"openb-pod-anchor,1000,1024,0,0,,LS,Running,100,1100,100\n")
	store := &fakeRecordStore{}

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
		"--seed=1",
		"--shrink=1.0",
		"--rho=0.03",
		"--iterations=1",
	}, &stderr, store.factory, func() (string, error) { return "fake-reference-commit", nil })
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	if len(store.runs) != 2 {
		t.Fatalf("run count = %d, want 2 (FGD and Tetris)", len(store.runs))
	}
	fgd := runForProfile(t, store.runs, fgdSchedulerProfile)

	peak := peakGPUMilli(t, fgd.transitions)
	if got := peak["gpu#0"]; got != 800 {
		t.Errorf("peak milli held on gpu#0 = %d, want 800 (two of the three milli=400 pods sharing the node's one GPU)", got)
	}
	for key, got := range peak {
		if got > 1000 {
			t.Errorf("peak milli held on %s = %d, want at most 1000 (one GPU's capacity): the same GPU was allocated twice", key, got)
		}
	}
}

// 2枚以上を要求するPod（num_gpu=2, gpu_milli=1000）が、配線（Filter/Reserve/Bind
// の annotation の書き込みと読み戻し）を通してもGPU 1枚ごとに正しく記録される
// ことを確かめる（round1 レビューの test Must: whole-GPU の経路が統合テストで
// 一度も通っていなかった）。
func TestRun_FGDPlacesWholeGPURequestOnTwoCards(t *testing.T) {
	nodesPath := writeTempCSV(t, "nodes.csv", "sn,cpu_milli,memory_mib,gpu,model\n"+
		"openb-node-0000,32000,262144,2,V100M16\n")
	podsPath := writeTempCSV(t, runTestPodsFile, "name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time\n"+
		"openb-pod-gpu-whole,1000,1024,2,1000,,LS,Running,0,1000,0\n"+
		"openb-pod-cpu,1000,1024,0,0,,LS,Running,30,1030,30\n")
	store := &fakeRecordStore{}

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
		"--seed=1",
		"--shrink=1.0",
		"--rho=0.03",
		"--iterations=1",
	}, &stderr, store.factory, func() (string, error) { return "fake-reference-commit", nil })
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	if len(store.runs) != 2 {
		t.Fatalf("run count = %d, want 2 (FGD and Tetris)", len(store.runs))
	}
	fgd := runForProfile(t, store.runs, fgdSchedulerProfile)

	gpuKeys := gpuIndexesUsed(fgd.transitions)
	if len(gpuKeys) != 2 {
		t.Fatalf("GPU keys used = %v, want exactly 2 distinct keys (one pod asking for 2 whole GPUs)", gpuKeys)
	}
	if _, ok := gpuKeys["gpu#0"]; !ok {
		t.Errorf("GPU keys used = %v, want gpu#0 among them (idle GPUs are taken in ascending order)", gpuKeys)
	}
	if _, ok := gpuKeys["gpu#1"]; !ok {
		t.Errorf("GPU keys used = %v, want gpu#1 among them (idle GPUs are taken in ascending order)", gpuKeys)
	}
}

// openb のノードの一覧は GPU の無いノードも含むが、このコマンドが作る入力の
// 版は GPU のあるノードだけのクラスタである（spec.md の決まり8、units/U02.md の
// 「GPU のあるノードの一覧（1213台）」）。GPU の無い大きなノードと GPU のある
// 小さなノードが混ざった一覧を渡し、小さなノードには載らない Pod を入れると、
// GPU の無いノードが落ちていれば「どのノードの容量も超える」として作る時点で
// エラーになり、落ちていなければそのまま実行できてしまう。
func TestRun_BuildsInputVersionFromGPUNodesOnly(t *testing.T) {
	nodesPath := writeTempCSV(t, "nodes.csv", "sn,cpu_milli,memory_mib,gpu,model\n"+
		"openb-node-cpu-only,64000,524288,0,\n"+
		"openb-node-gpu,8000,65536,2,V100M16\n")
	podsPath := writeTempCSV(t, runTestPodsFile, "name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time\n"+
		"openb-pod-cpu-heavy,16000,1024,0,0,,LS,Running,0,1000,0\n"+
		"openb-pod-small,1000,1024,0,0,,LS,Running,30,1030,30\n")
	store := &fakeRecordStore{}

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
		"--seed=1",
		"--shrink=1.0",
		"--rho=0.03",
	}, &stderr, store.factory, func() (string, error) { return "fake-reference-commit", nil })
	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero: the CPU-only node was used as if it were part of the cluster")
	}
	if !strings.Contains(stderr.String(), "openb-pod-cpu-heavy") {
		t.Errorf("stderr = %q, want it to name the pod that fits no GPU node", stderr.String())
	}
	if len(store.runs) != 0 {
		t.Errorf("run count = %d, want 0", len(store.runs))
	}
}

// --iterations が1未満なら、何も実行せずに失敗する。
func TestRun_FailsWhenIterationsLessThanOne(t *testing.T) {
	nodesPath := writeTempCSV(t, "nodes.csv", runTestNodesCSV)
	podsPath := writeTempCSV(t, runTestPodsFile, runTestPodsCSV)
	store := &fakeRecordStore{}

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
		"--iterations=0",
	}, &stderr, store.factory, func() (string, error) { return "fake-reference-commit", nil })
	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if len(store.runs) != 0 {
		t.Errorf("run count = %d, want 0", len(store.runs))
	}
}

// reference のコミットを取れなければ、何も実行せずに失敗する。コミットを
// 名乗れないまま記録を書くと、どのツリーが動いたのか分からない記録ができる
// ためである。
func TestRun_FailsWhenReferenceCommitCannotBeObtained(t *testing.T) {
	nodesPath := writeTempCSV(t, "nodes.csv", runTestNodesCSV)
	podsPath := writeTempCSV(t, runTestPodsFile, runTestPodsCSV)
	store := &fakeRecordStore{}

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
		"--shrink=1.0",
		"--rho=0.03",
	}, &stderr, store.factory, func() (string, error) {
		return "", errors.New("git is unavailable")
	})
	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if len(store.runs) != 0 {
		t.Errorf("run count = %d, want 0", len(store.runs))
	}
	if !strings.Contains(stderr.String(), "git is unavailable") {
		t.Errorf("stderr = %q, want it to carry the provider's error", stderr.String())
	}
}

// --rho が有限な数でなければ、何も実行せずに失敗する。+Inf は
// scenario.Build の検証（NaN と 0 以下だけを弾く）を素通りし、
// scenarioID が作る "rho+Inf" が definition.NewScenario の ID の制約
// （^[a-zA-Z][a-zA-Z0-9-]*$）に外れて panic するためである。
func TestRun_FailsWhenRhoIsNotFinite(t *testing.T) {
	for _, rho := range []string{"+Inf", "-Inf", "NaN"} {
		t.Run(rho, func(t *testing.T) {
			nodesPath := writeTempCSV(t, "nodes.csv", runTestNodesCSV)
			podsPath := writeTempCSV(t, runTestPodsFile, runTestPodsCSV)
			store := &fakeRecordStore{}

			var stderr bytes.Buffer
			code := run([]string{
				"--nodes=" + nodesPath,
				"--pods=" + podsPath,
				"--rho=" + rho,
			}, &stderr, store.factory, func() (string, error) { return "fake-reference-commit", nil })
			if code != 2 {
				t.Errorf("exit code = %d, want 2 (stderr: %s)", code, stderr.String())
			}
			if len(store.runs) != 0 {
				t.Errorf("run count = %d, want 0", len(store.runs))
			}
		})
	}
}

// pods CSV のファイル名が openb で始まらなければ、記録のヘッダが実際と
// 違うトレースを名乗ってしまうので、実行せずに失敗する。
func TestRun_FailsWhenPodsFileDoesNotStartWithTraceName(t *testing.T) {
	nodesPath := writeTempCSV(t, "nodes.csv", runTestNodesCSV)
	podsPath := writeTempCSV(t, "pods.csv", runTestPodsCSV)
	store := &fakeRecordStore{}

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
	}, &stderr, store.factory, func() (string, error) { return "fake-reference-commit", nil })
	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if len(store.runs) != 0 {
		t.Errorf("run count = %d, want 0", len(store.runs))
	}
}

// FGD と Tetris のどちらの記録も、GPU のノードの容量に gpu#0・gpu#1 のような 1 個ごとの
// キーが並び、GPU を求めるタスクの作成の行の request_detail に、そのタスクが求める GPU
// の 1 個ずつの量が出る。GPU の書き方は reference のアダプターだけが知っていても、実験者
// は記録から GPU の容量・割当・要求を読める。
func TestRun_BothSchedulersRecordsTellEachGPUOfANodeAndTheGPUsAPodAsksFor(t *testing.T) {
	nodesPath := writeTempCSV(t, "nodes.csv", "sn,cpu_milli,memory_mib,gpu,model\n"+
		"openb-node-0000,32000,262144,2,V100M16\n")
	podsPath := writeTempCSV(t, runTestPodsFile, "name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time\n"+
		"openb-pod-gpu,1000,1024,2,500,,LS,Running,0,1000,0\n"+
		"openb-pod-cpu,1000,1024,0,0,,LS,Running,30,1030,30\n")
	store := &fakeRecordStore{}

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
		"--seed=1",
		"--shrink=1.0",
		"--rho=0.03",
	}, &stderr, store.factory, func() (string, error) { return "fake-reference-commit", nil })
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}

	for _, profile := range []string{fgdSchedulerProfile, tetrisSchedulerProfile} {
		r := runForProfile(t, store.runs, profile)
		wantCapacity := map[string]any{"gpu#0": "1000", "gpu#1": "1000"}
		var gotCapacity map[string]any
		var gotDetails []any
		for _, tr := range r.transitions {
			if tr["operation"] == "register_node" && tr["state"] == "resource_capacity" {
				gotCapacity, _ = tr["after"].(map[string]any)
			}
			if imm, ok := tr["task_immutable"].(map[string]any); ok && tr["operation"] == "create_task" {
				if detail, ok := imm["request_detail"].(map[string]any); ok {
					gotDetails = append(gotDetails, detail["gpu"])
				}
			}
		}
		for key, want := range wantCapacity {
			if gotCapacity[key] != want {
				t.Errorf("%s: node capacity = %v, want %s: %v", profile, gotCapacity, key, want)
			}
		}
		if len(gotDetails) != 1 || !reflect.DeepEqual(gotDetails[0], []any{"500", "500"}) {
			t.Errorf("%s: request_detail of the tasks that ask for a GPU = %v, want one task asking [500 500]", profile, gotDetails)
		}
	}
}
