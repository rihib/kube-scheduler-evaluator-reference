package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/consts"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/tetris"
	"github.com/pfnet/kube-scheduler-evaluator/cmd/evaluator"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

// fakeRecordStore stands in for where records are written. It keeps each run's
// scenario ID, header (the first line written) and transitions, in the order the
// runs started.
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
	r := &fakeRun{scenarioID: info.ScenarioID}
	s.runs = append(s.runs, r)
	return &fakeRecordWriter{run: r}, nil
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

func profileOf(r *fakeRun) string {
	sched, _ := r.header["scheduler"].(map[string]any)
	profile, _ := sched["profile"].(string)
	return profile
}

func profilesOf(runs []*fakeRun) []string {
	var profiles []string
	for _, r := range runs {
		profiles = append(profiles, profileOf(r))
	}
	return profiles
}

// podSchedulerName is a name no registered scheduler claims, so a run only places
// the Pod if Run rewrites it to the chosen scheduler's name.
const podSchedulerName = "name-no-scheduler-claims"

// oneNodeOnePodScenario is a CPU-only input: one node, then one Pod that runs for an
// hour. Its Pod asks for podSchedulerName.
func oneNodeOnePodScenario() Scenario {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-0"},
		Status: corev1.NodeStatus{
			Capacity: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("4000m"),
				corev1.ResourceMemory: resource.MustParse("8Gi"),
				corev1.ResourcePods:   resource.MustParse("110"),
			},
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("4000m"),
				corev1.ResourceMemory: resource.MustParse("8Gi"),
				corev1.ResourcePods:   resource.MustParse("110"),
			},
		},
	}
	node.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Node"))

	labels := map[string]string{"app": "job"}
	job := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name: "job-0", Namespace: "default",
		},
		Spec: appsv1.ReplicaSetSpec{
			Replicas: ptr.To[int32](1),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: labels,
					Annotations: map[string]string{
						definition.ExecutionDurationAnnotationKey(consts.UserID): time.Hour.String(),
					},
				},
				Spec: corev1.PodSpec{
					SchedulerName: podSchedulerName,
					Containers: []corev1.Container{{
						Name:  "c",
						Image: "registry.example.com/c:1.0",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1000m")},
							Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1000m")},
						},
					}},
				},
			},
		},
	}
	job.SetGroupVersionKind(appsv1.SchemeGroupVersion.WithKind("ReplicaSet"))

	return Scenario{
		Name: "test-input",
		Events: []definition.Event{
			definition.NewEvent(definition.EventTypeCreate, node, time.Second),
			definition.NewEvent(definition.EventTypeCreate, job, time.Second),
		},
	}
}

func baseParams(store *fakeRecordStore, stderr *bytes.Buffer, schedulers ...string) Params {
	return Params{
		Scenario:            oneNodeOnePodScenario(),
		Schedulers:          schedulers,
		Iterations:          1,
		Identity:            definition.RunIdentity{InputID: "input-v1", Seed: "7", Params: map[string]string{"rho": "0.5", "shrink": "0.05"}},
		RecordWriterFactory: store.factory,
		ReferenceCommit:     func() (string, error) { return "fake-commit", nil },
		EvaluatorVersion:    func() (string, error) { return "fake-evaluator-version", nil },
		Stderr:              stderr,
	}
}

// スケジューラに Tetris だけを指定すると、Tetris の記録が 1 つだけできる。
func TestRun_RunsOnlyTheSelectedScheduler(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer

	code := Run(context.Background(), baseParams(store, &stderr, "tetris"))

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	if got := profilesOf(store.runs); len(got) != 1 || got[0] != "Tetris" {
		t.Fatalf("run profiles = %v, want [Tetris]", got)
	}
}

// Tetris、FGD の順に指定すると、その順に 1 つずつ流れる。
func TestRun_RunsSchedulersInTheOrderNamed(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer

	code := Run(context.Background(), baseParams(store, &stderr, "tetris", "fgd"))

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	if got := profilesOf(store.runs); len(got) != 2 || got[0] != "Tetris" || got[1] != "FGD" {
		t.Fatalf("run profiles in order = %v, want [Tetris FGD]", got)
	}
}

// 登録表に無い名前を指定すると、何も流さずに失敗し、その名前を知らせる。
func TestRun_FailsWithoutRunningWhenSchedulerNameIsUnknown(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer

	code := Run(context.Background(), baseParams(store, &stderr, "tetris", "no-such-scheduler"))

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if len(store.runs) != 0 {
		t.Errorf("run count = %d, want 0 (nothing runs when any name is unknown)", len(store.runs))
	}
	if !strings.Contains(stderr.String(), "no-such-scheduler") {
		t.Errorf("stderr = %q, want it to name the unknown scheduler", stderr.String())
	}
}

// 実験が自分だけに足したスケジューラは、共通の登録表のスケジューラと並べて名前で選べ、
// 足していない実験からは選べない。
func TestRun_SchedulersAnExperimentAddsAreChosenByNameAlongsideTheCommonOnes(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer
	p := baseParams(store, &stderr, "my-tetris", "tetris")
	p.ExtraSchedulers = Registry{
		"my-tetris": func([]definition.Event, []adapter.Adapter) (Assembly, error) {
			return Custom("My Tetris", "my-tetris", tetris.New()), nil
		},
	}

	code := Run(context.Background(), p)

	if code != 0 || len(store.runs) != 2 {
		t.Fatalf("exit code = %d, runs = %d, want 0 and 2 (stderr: %s)", code, len(store.runs), stderr.String())
	}
	if got := profilesOf(store.runs); !reflect.DeepEqual(got, []string{"My Tetris", "Tetris"}) {
		t.Errorf("profiles = %v, want the added scheduler and the common Tetris", got)
	}

	var again bytes.Buffer
	other := &fakeRecordStore{}
	if code := Run(context.Background(), baseParams(other, &again, "my-tetris")); code == 0 || len(other.runs) != 0 {
		t.Errorf("an experiment that did not add my-tetris: exit code = %d, runs = %d, want a failure with no run", code, len(other.runs))
	}
}

// 実験が足したスケジューラの名前が共通の登録表の名前と同じなら、黙って差し替えずに、何も流さず
// 失敗してその名前を知らせる。大文字を含む名前も、選べなくなるので同じく断る。
func TestRun_RefusesAnAddedSchedulerWhoseNameCannotBeChosenOrShadowsACommonOne(t *testing.T) {
	build := func([]definition.Event, []adapter.Adapter) (Assembly, error) {
		return Custom("Mine", "mine", tetris.New()), nil
	}
	for _, name := range []string{"fgd", "My-Tetris"} {
		t.Run(name, func(t *testing.T) {
			store := &fakeRecordStore{}
			var stderr bytes.Buffer
			p := baseParams(store, &stderr, "tetris")
			p.ExtraSchedulers = Registry{name: build}

			code := Run(context.Background(), p)

			if code != 2 || len(store.runs) != 0 {
				t.Errorf("exit code = %d, runs = %d, want 2 and no run", code, len(store.runs))
			}
			if !strings.Contains(stderr.String(), name) {
				t.Errorf("stderr = %q, want it to name %q", stderr.String(), name)
			}
		})
	}
}

// スケジューラを 1 つも指定しなければ、何も流さずに失敗する。
func TestRun_FailsWhenNoSchedulerIsNamed(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer

	code := Run(context.Background(), baseParams(store, &stderr))

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if len(store.runs) != 0 {
		t.Errorf("run count = %d, want 0", len(store.runs))
	}
}

// 記録を区別する scenarioID は、シナリオの名前とスケジューラの名前をつないだもの。
func TestRun_ScenarioIDJoinsScenarioNameAndSchedulerName(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer

	code := Run(context.Background(), baseParams(store, &stderr, "tetris", "fgd"))

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	if len(store.runs) != 2 {
		t.Fatalf("run count = %d, want 2", len(store.runs))
	}
	if got, want := store.runs[0].scenarioID, "scenario-test-input-tetris"; got != want {
		t.Errorf("first scenarioID = %q, want %q", got, want)
	}
	if got, want := store.runs[1].scenarioID, "scenario-test-input-fgd"; got != want {
		t.Errorf("second scenarioID = %q, want %q", got, want)
	}
}

// 記録の先頭の行は、呼び出し元が渡した入力の項目、reference の commit、動かした
// スケジューラの説明で埋まる。
func TestRun_FillsHeaderFromIdentityCommitAndSchedulerDescription(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer

	code := Run(context.Background(), baseParams(store, &stderr, "fgd"))

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	if len(store.runs) != 1 {
		t.Fatalf("run count = %d, want 1", len(store.runs))
	}
	header := store.runs[0].header
	input, _ := header["input"].(map[string]any)
	if input["id"] != "input-v1" || input["seed"] != "7" {
		t.Errorf("header input.id, input.seed = %v, %v, want input-v1, 7", input["id"], input["seed"])
	}
	wantParams := map[string]any{"rho": "0.5", "shrink": "0.05"}
	if !reflect.DeepEqual(input["params"], wantParams) {
		t.Errorf("header input.params = %v, want %v", input["params"], wantParams)
	}
	execution, _ := header["execution"].(map[string]any)
	if execution["caller_commit"] != "fake-commit" {
		t.Errorf("header execution.caller_commit = %v, want fake-commit", execution["caller_commit"])
	}
	if execution["evaluator_version"] != "fake-evaluator-version" {
		t.Errorf("header execution.evaluator_version = %v, want fake-evaluator-version", execution["evaluator_version"])
	}
	if got := profileOf(store.runs[0]); got != "FGD" {
		t.Errorf("header scheduler.profile = %q, want %q", got, "FGD")
	}
}

// 入力の Pod がどの名前のスケジューラを指していても、選んだスケジューラに合わせて
// Run が名前を付け直すので、kube-scheduler で動かす FGD でも Pod が置かれて完了する。
func TestRun_AssignsPodsToTheChosenScheduler(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer
	// A Pod no profile claims stays pending forever, so the run would never return.
	done := make(chan int, 1)
	go func() { done <- Run(context.Background(), baseParams(store, &stderr, "fgd")) }()
	var code int
	select {
	case code = <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("Run did not finish: the Pod was not handed to the chosen scheduler")
	}

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	if len(store.runs) != 1 {
		t.Fatalf("run count = %d, want 1", len(store.runs))
	}
	var completed bool
	for _, tr := range store.runs[0].transitions {
		if tr["operation"] == "complete" && tr["state"] == "instance_status" && tr["after"] == "completed" {
			completed = true
		}
	}
	if !completed {
		t.Errorf("no transition recorded the Pod completing: %+v", store.runs[0].transitions)
	}
}

// 反復の回数が 1 未満なら、何も流さずに失敗する。
func TestRun_FailsWhenIterationsLessThanOne(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer
	p := baseParams(store, &stderr, "tetris")
	p.Iterations = 0

	code := Run(context.Background(), p)

	if code == 0 || len(store.runs) != 0 {
		t.Errorf("exit code = %d, runs = %d, want nonzero and no runs", code, len(store.runs))
	}
}

// reference の commit を取れなければ、commit を名乗れない記録ができるのを避けるため、
// 何も流さずに失敗する。
func TestRun_FailsWhenReferenceCommitCannotBeObtained(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer
	p := baseParams(store, &stderr, "tetris")
	p.ReferenceCommit = func() (string, error) { return "", context.DeadlineExceeded }

	code := Run(context.Background(), p)

	if code == 0 || len(store.runs) != 0 {
		t.Errorf("exit code = %d, runs = %d, want nonzero and no runs", code, len(store.runs))
	}
}

// probeAdapter reads one key of capacity 5 from every node and nothing from Pods, so that
// a record shows whether the adapter was given to the evaluator.
type probeAdapter struct{}

func (probeAdapter) Kind() string             { return "probe" }
func (probeAdapter) OwnedResources() []string { return nil }
func (probeAdapter) NodeKeys(*corev1.Node) (definition.Resources, error) {
	return definition.NewResources(map[string]int64{"probe-0": 5}), nil
}
func (probeAdapter) RequestDetail(*corev1.Pod) (definition.RequestDetail, error) {
	return definition.RequestDetail{}, nil
}
func (probeAdapter) Allocation(*corev1.Pod) (definition.Resources, error) {
	return definition.Resources{}, nil
}
func (probeAdapter) Satisfies(definition.RequestDetail, definition.Resources) error { return nil }
func (probeAdapter) WriteAllocation(*corev1.Binding, definition.Resources) error    { return nil }
func (probeAdapter) Choose(definition.Resources, definition.RequestDetail) (definition.Resources, bool, error) {
	return definition.Resources{}, true, nil
}

// 渡したアダプターが、evaluator に届き、ノードの容量の記録に出る。
func TestRun_GivesTheAdaptersToTheEvaluator(t *testing.T) {
	for _, scheduler := range []string{"tetris", "default"} {
		t.Run(scheduler, func(t *testing.T) {
			store := &fakeRecordStore{}
			var stderr bytes.Buffer
			p := baseParams(store, &stderr, scheduler)
			p.Adapters = []adapter.Adapter{probeAdapter{}}

			code := Run(context.Background(), p)

			if code != 0 || len(store.runs) != 1 {
				t.Fatalf("exit code = %d, runs = %d, want 0 and one run (stderr: %s)", code, len(store.runs), stderr.String())
			}
			var capacity map[string]any
			for _, tr := range store.runs[0].transitions {
				if tr["operation"] == "register_node" && tr["state"] == "resource_capacity" {
					capacity, _ = tr["after"].(map[string]any)
				}
			}
			if capacity["probe-0"] != "5" {
				t.Errorf("resource_capacity = %v, want the adapter's probe-0 key of 5", capacity)
			}
		})
	}
}

// メトリクスの送り先が絶対 URL でなければ、evaluator が panic する前に、何も流さずに
// 失敗し、どのフラグが悪いかを知らせる。
func TestRun_FailsWithoutRunningWhenMetricsURLIsNotAbsolute(t *testing.T) {
	for _, bad := range []string{"localhost:8428", "http//host", "/just/a/path"} {
		store := &fakeRecordStore{}
		var stderr bytes.Buffer
		p := baseParams(store, &stderr, "tetris")
		p.MetricsURL = bad

		code := Run(context.Background(), p)

		if code != 2 || len(store.runs) != 0 {
			t.Errorf("metrics URL %q: exit code = %d, runs = %d, want 2 and no runs", bad, code, len(store.runs))
		}
		if !strings.Contains(stderr.String(), "--metrics-url") {
			t.Errorf("metrics URL %q: stderr = %q, want it to name --metrics-url", bad, stderr.String())
		}
	}
}

// 登録表の名前は大文字小文字を区別せず、前後の空白は ParseSchedulers が落とすので、
// "FGD" と " tetris " でも流れ、scenarioID には小文字の登録名が使われる。
func TestRun_SchedulerNamesIgnoreCaseAndSurroundingBlanks(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer

	code := Run(context.Background(), baseParams(store, &stderr, ParseSchedulers("FGD, tetris ,")...))

	if code != 0 || len(store.runs) != 2 {
		t.Fatalf("exit code = %d, runs = %d, want 0 and 2 (stderr: %s)", code, len(store.runs), stderr.String())
	}
	if store.runs[0].scenarioID != "scenario-test-input-fgd" || store.runs[1].scenarioID != "scenario-test-input-tetris" {
		t.Errorf("scenarioIDs = %q, %q, want the lower-case registered names", store.runs[0].scenarioID, store.runs[1].scenarioID)
	}
}
