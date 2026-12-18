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
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/tetris"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/tiebreak"
	"github.com/pfnet/kube-scheduler-evaluator/cmd/evaluator"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

type fakeRecordStore struct {
	mu   sync.Mutex
	runs []*fakeRun
}

type fakeRun struct {
	mu          sync.Mutex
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
	w.run.mu.Lock()
	defer w.run.mu.Unlock()
	w.run.transitions = append(w.run.transitions, m)
	return nil
}

func (r *fakeRun) snapshot() []map[string]any {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]map[string]any(nil), r.transitions...)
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

const podSchedulerName = "name-no-scheduler-claims"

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

func TestRun_TheAlibabaNameOrderSchedulerIsNotOneEveryExperimentCanChoose(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer

	code := Run(context.Background(), baseParams(store, &stderr, "alibaba-name-order"))

	if code != 2 || len(store.runs) != 0 {
		t.Errorf("exit code = %d, runs = %d, want 2 and no run (stderr: %s)", code, len(store.runs), stderr.String())
	}
	if !strings.Contains(stderr.String(), "alibaba-name-order") {
		t.Errorf("stderr = %q, want it to name alibaba-name-order", stderr.String())
	}
}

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

func TestRun_RefusesAConfiguredSchedulerThatIsNotACommonOneOrWhoseNameHasCapitals(t *testing.T) {
	build := func([]definition.Event, []adapter.Adapter) (Assembly, error) {
		return Custom("Mine", "mine", tetris.New()), nil
	}
	for _, name := range []string{"mine", "FGD"} {
		t.Run(name, func(t *testing.T) {
			store := &fakeRecordStore{}
			var stderr bytes.Buffer
			p := baseParams(store, &stderr, "tetris")
			p.ConfiguredSchedulers = Registry{name: build}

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

func TestRun_NamesEveryConfiguredSchedulerThatIsNotACommonOneInSortedOrder(t *testing.T) {
	build := func([]definition.Event, []adapter.Adapter) (Assembly, error) {
		return Custom("Mine", "mine", tetris.New()), nil
	}
	store := &fakeRecordStore{}
	var stderr bytes.Buffer
	p := baseParams(store, &stderr, "tetris")
	p.ConfiguredSchedulers = Registry{"zeta": build, "alpha": build, "mid": build}

	code := Run(context.Background(), p)

	if code != 2 || len(store.runs) != 0 {
		t.Fatalf("exit code = %d, runs = %d, want 2 and no run", code, len(store.runs))
	}
	if !strings.Contains(stderr.String(), `"alpha", "mid", "zeta"`) {
		t.Errorf("stderr = %q, want it to name alpha, mid and zeta in that order", stderr.String())
	}
}

func TestRun_ExternalModeRefusesACommonSchedulerThatAnExperimentReplacedWithOneThatAddsPlugins(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer
	p := baseParams(store, &stderr, "default")
	p.External = true
	p.ConfiguredSchedulers = Registry{"default": FGD(fgd.Options{})}

	code := Run(context.Background(), p)

	if code != 2 || len(store.runs) != 0 {
		t.Fatalf("exit code = %d, runs = %d, want 2 and no run", code, len(store.runs))
	}
	if !strings.Contains(stderr.String(), "default") {
		t.Errorf("stderr = %q, want it to name default", stderr.String())
	}
}

func TestRun_AConfiguredSchedulerReplacesTheCommonOneOfTheSameName(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer
	p := baseParams(store, &stderr, "fgd")
	p.ConfiguredSchedulers = Registry{
		"fgd": func([]definition.Event, []adapter.Adapter) (Assembly, error) {
			return KubeScheduler("Configured FGD", "default-scheduler", nil), nil
		},
	}

	code := Run(context.Background(), p)

	if code != 0 || len(store.runs) != 1 {
		t.Fatalf("exit code = %d, runs = %d, want 0 and 1 (stderr: %s)", code, len(store.runs), stderr.String())
	}
	if got := profileOf(store.runs[0]); got != "Configured FGD" {
		t.Errorf("profile = %q, want Configured FGD", got)
	}
}

func assignedPodCount(r *fakeRun, node string) int {
	return assignedPodCountIn(r.snapshot(), node)
}

func assignedPodCountIn(transitions []map[string]any, node string) int {
	count := 0
	for _, tr := range transitions {
		placedOn, _ := tr["after"].(string)
		isPlacedOnANode := placedOn != ""
		if tr["operation"] == "assign_node" && tr["state"] == "assigned_node" && isPlacedOnANode && (node == "" || placedOn == node) {
			count++
		}
	}
	return count
}

func createdTaskCount(r *fakeRun) int {
	count := 0
	for _, tr := range r.snapshot() {
		if tr["operation"] == "create_task" && tr["state"] == "instance_status" {
			count++
		}
	}
	return count
}

const windowForAWronglyPlacedPod = 500 * time.Millisecond

func waitForRunToHaveCreatedTasks(t *testing.T, store *fakeRecordStore, want int) *fakeRun {
	t.Helper()
	deadline := time.After(60 * time.Second)
	for {
		store.mu.Lock()
		var run *fakeRun
		if len(store.runs) > 0 {
			run = store.runs[0]
		}
		store.mu.Unlock()
		if run != nil && createdTaskCount(run) >= want {
			return run
		}
		select {
		case <-deadline:
			t.Fatalf("the run did not create %d tasks in 60s", want)
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func TestRun_FGDMatchedToTheOriginalDoesNotPlaceAPodAfterANodeAppearsOnceTheNodesWereRanked(t *testing.T) {
	base := oneNodeOnePodScenario()
	node := func(name string) definition.Event {
		n := base.Events[0].Object().(*corev1.Node).DeepCopy()
		n.Name = name
		return definition.NewEvent(definition.EventTypeCreate, n, time.Second)
	}
	job := func(name string) definition.Event {
		j := base.Events[1].Object().(*appsv1.ReplicaSet).DeepCopy()
		j.Name = name
		return definition.NewEvent(definition.EventTypeCreate, j, time.Second)
	}
	scenario := Scenario{Name: "test-input", Events: []definition.Event{
		node("node-0"), node("node-1"), job("job-0"), node("node-2"), job("job-1"),
	}}
	store := &fakeRecordStore{}
	var stderr bytes.Buffer
	p := baseParams(store, &stderr, "fgd")
	p.Scenario = scenario
	p.ConfiguredSchedulers = Registry{"fgd": FGD(fgd.Options{TieBreak: tiebreak.BySeed(7)})}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan int, 1)
	go func() { done <- Run(ctx, p) }()
	run := waitForRunToHaveCreatedTasks(t, store, 2)
	time.Sleep(windowForAWronglyPlacedPod)
	beforeCancel := run.snapshot()
	cancel()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatalf("Run did not return in 30s after its context ended (stderr: %s)", stderr.String())
	}

	if assigned := assignedPodCountIn(beforeCancel, ""); assigned != 1 {
		t.Errorf("pods assigned to a node = %d, want 1: the pod after the new node appeared must not be placed, because the ranks fixed by the seed would change mid-run", assigned)
	}
}

func TestRun_DoesNotRefuseFGDMatchedToTheOriginalTieBreak(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer
	p := baseParams(store, &stderr, "fgd")
	p.ConfiguredSchedulers = Registry{"fgd": FGD(fgd.Options{TieBreak: tiebreak.BySeed(7)})}

	code := Run(context.Background(), p)

	if code != 0 || len(store.runs) != 1 {
		t.Fatalf("exit code = %d, runs = %d, want 0 and 1 (stderr: %s)", code, len(store.runs), stderr.String())
	}
	if got := profileOf(store.runs[0]); got != "FGD" {
		t.Errorf("profile = %q, want FGD", got)
	}
	if assigned := assignedPodCount(store.runs[0], "node-0"); assigned != 1 {
		t.Errorf("pods assigned to node-0 = %d, want 1", assigned)
	}
}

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

func TestRun_AssignsPodsToTheChosenScheduler(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer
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

type probeAdapter struct{}

func (probeAdapter) Kind() string { return "probe" }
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

func TestRun_ExternalModeRefusesWithoutRunningASchedulerThatIsNotKubeScheduler(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer
	p := baseParams(store, &stderr, "tetris")
	p.External = true

	code := Run(context.Background(), p)

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if len(store.runs) != 0 {
		t.Errorf("run count = %d, want 0 (nothing runs when a scheduler cannot run externally)", len(store.runs))
	}
	if !strings.Contains(stderr.String(), "tetris") {
		t.Errorf("stderr = %q, want it to name tetris", stderr.String())
	}
}

func TestRun_ExternalModeRefusesWithoutRunningAKubeSchedulerThatAddsPlugins(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer
	p := baseParams(store, &stderr, "fgd")
	p.External = true

	code := Run(context.Background(), p)

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if len(store.runs) != 0 {
		t.Errorf("run count = %d, want 0", len(store.runs))
	}
	if !strings.Contains(stderr.String(), "fgd") {
		t.Errorf("stderr = %q, want it to name fgd", stderr.String())
	}
}

func TestRun_ExternalModeNamesEveryRefusedSchedulerAndNotTheOnesThatCanRun(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer
	p := baseParams(store, &stderr, "default", "tetris", "fgd")
	p.External = true

	Run(context.Background(), p)

	if len(store.runs) != 0 {
		t.Errorf("run count = %d, want 0 (the refusal comes before the first run)", len(store.runs))
	}
	for _, refused := range []string{"tetris", "fgd"} {
		if !strings.Contains(stderr.String(), refused) {
			t.Errorf("stderr = %q, want it to name %s", stderr.String(), refused)
		}
	}
	if strings.Contains(stderr.String(), "default") {
		t.Errorf("stderr = %q, must not name default, which can run externally", stderr.String())
	}
}

func TestRun_ExternalModeRefusesASchedulerAnExperimentAdds(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer
	p := baseParams(store, &stderr, "added")
	p.External = true
	p.ExtraSchedulers = Registry{
		"added": func([]definition.Event, []adapter.Adapter) (Assembly, error) {
			return Custom("Added", "added", func() (definition.Scheduler, error) { return nil, nil }), nil
		},
	}

	code := Run(context.Background(), p)

	if code == 0 || len(store.runs) != 0 {
		t.Errorf("exit code = %d, runs = %d, want nonzero and 0", code, len(store.runs))
	}
	if !strings.Contains(stderr.String(), "added") {
		t.Errorf("stderr = %q, want it to name added", stderr.String())
	}
}

func oneNodeOnePodThatDoesNotFitScenario() Scenario {
	s := oneNodeOnePodScenario()
	job := s.Events[1].Object().(*appsv1.ReplicaSet)
	delete(job.Spec.Template.Annotations, definition.ExecutionDurationAnnotationKey(consts.UserID))
	cpu := resource.MustParse("8000m")
	job.Spec.Template.Spec.Containers[0].Resources = corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: cpu},
		Limits:   corev1.ResourceList{corev1.ResourceCPU: cpu},
	}
	return s
}

func rejectLines(r *fakeRun) []map[string]any {
	var rejects []map[string]any
	for _, tr := range r.transitions {
		if tr["operation"] == "reject" {
			rejects = append(rejects, tr)
		}
	}
	return rejects
}

func TestRun_RejectsAPodNoNodeCanHoldWhenTheExperimentChoosesToReject(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer
	params := baseParams(store, &stderr, "fgd")
	params.Scenario = oneNodeOnePodThatDoesNotFitScenario()
	params.UnschedulablePolicy = definition.RejectUnschedulable

	code := Run(context.Background(), params)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	rejects := rejectLines(store.runs[0])
	if len(rejects) != 1 || rejects[0]["before"] != "pending" || rejects[0]["after"] != "rejected" {
		t.Errorf("reject lines = %+v, want one that moves the instance from pending to rejected", rejects)
	}
}

func TestRun_KeepsAPodNoNodeCanHoldWaitingWhenTheExperimentDoesNotChoose(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer
	params := baseParams(store, &stderr, "fgd")
	params.Scenario = oneNodeOnePodThatDoesNotFitScenario()

	code := Run(context.Background(), params)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	if rejects := rejectLines(store.runs[0]); len(rejects) != 0 {
		t.Errorf("reject lines = %+v, want none", rejects)
	}
}

func TestRun_TheAlibabaRandomSchedulerIsNotOneEveryExperimentCanChoose(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer

	code := Run(context.Background(), baseParams(store, &stderr, "alibaba-random"))

	if code != 2 || len(store.runs) != 0 {
		t.Errorf("exit code = %d, runs = %d, want 2 and no run (stderr: %s)", code, len(store.runs), stderr.String())
	}
	if !strings.Contains(stderr.String(), "alibaba-random") {
		t.Errorf("stderr = %q, want it to name alibaba-random", stderr.String())
	}
}

func TestRun_TheAlibabaBestFitSchedulersAreNotOnesEveryExperimentCanChoose(t *testing.T) {
	for _, name := range []string{"bestfit", "bestfit-random-tie-break"} {
		t.Run(name, func(t *testing.T) {
			store := &fakeRecordStore{}
			var stderr bytes.Buffer

			code := Run(context.Background(), baseParams(store, &stderr, name))

			if code != 2 || len(store.runs) != 0 {
				t.Errorf("exit code = %d, runs = %d, want 2 and no run (stderr: %s)", code, len(store.runs), stderr.String())
			}
			if !strings.Contains(stderr.String(), name) {
				t.Errorf("stderr = %q, want it to name %s", stderr.String(), name)
			}
		})
	}
}

func TestRun_TheAlibabaGpuPackingSchedulersAreNotOnesEveryExperimentCanChoose(t *testing.T) {
	for _, name := range []string{"gpupacking", "gpupacking-random-tie-break"} {
		t.Run(name, func(t *testing.T) {
			store := &fakeRecordStore{}
			var stderr bytes.Buffer

			code := Run(context.Background(), baseParams(store, &stderr, name))

			if code != 2 || len(store.runs) != 0 {
				t.Errorf("exit code = %d, runs = %d, want 2 and no run (stderr: %s)", code, len(store.runs), stderr.String())
			}
			if !strings.Contains(stderr.String(), name) {
				t.Errorf("stderr = %q, want it to name %s", stderr.String(), name)
			}
		})
	}
}

func TestRun_TheAlibabaGpuClusteringSchedulersAreNotOnesEveryExperimentCanChoose(t *testing.T) {
	for _, name := range []string{"gpuclustering", "gpuclustering-random-tie-break"} {
		t.Run(name, func(t *testing.T) {
			store := &fakeRecordStore{}
			var stderr bytes.Buffer

			code := Run(context.Background(), baseParams(store, &stderr, name))

			if code != 2 || len(store.runs) != 0 {
				t.Errorf("exit code = %d, runs = %d, want 2 and no run (stderr: %s)", code, len(store.runs), stderr.String())
			}
			if !strings.Contains(stderr.String(), name) {
				t.Errorf("stderr = %q, want it to name %s", stderr.String(), name)
			}
		})
	}
}

func TestRun_TheAlibabaDotProdSchedulersAreNotOnesEveryExperimentCanChoose(t *testing.T) {
	for _, name := range []string{"dotprod", "dotprod-random-tie-break"} {
		t.Run(name, func(t *testing.T) {
			store := &fakeRecordStore{}
			var stderr bytes.Buffer

			code := Run(context.Background(), baseParams(store, &stderr, name))

			if code != 2 || len(store.runs) != 0 {
				t.Errorf("exit code = %d, runs = %d, want 2 and no run (stderr: %s)", code, len(store.runs), stderr.String())
			}
			if !strings.Contains(stderr.String(), name) {
				t.Errorf("stderr = %q, want it to name %s", stderr.String(), name)
			}
		})
	}
}
