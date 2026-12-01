// Command run builds one openb input version and runs it through the evaluator twice,
// once with FGD and once with Tetris (units/U05.md, units/U06.md), writing each run's
// transition record (experiment1-pilot's units/U03.md), whose header identifies the
// input version and which scheduler produced it, and printing how long each run took
// (units/U05.md "1 本ごとにかかった時間を表示する").
//
// It replaces the single-kube-scheduler-profile "run" this package held through
// U01-U04 (units/U05.md's Implementation Decisions "予備実験の実行のコマンドを
// 置き換える"); the plumbing that command kept working (building one input version,
// repeating a run the requested number of iterations, writing each run's record) is
// unchanged here.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/consts"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/tetris"
	"github.com/pfnet/kube-scheduler-evaluator/cmd/evaluator"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

// traceName identifies the input trace in the transition record's header
// (experiment1-pilot's units/U03.md: "入力の情報は、トレースの名前と版、変換
// 規則の版（reference のコミット）、入力の版のシード、ρ である"). This
// command only runs against the openb trace.
const traceName = "openb"

// fgdSchedulerProfile describes, for the transition record's header
// (experiment1-pilot's units/U03.md: "スケジューラの情報は、profile の設定で
// ある"), the FGD run (units/U05.md). aggregate/aggregate.py groups runs by this
// string to diff one scheduler against another (Tetris, added in units/U06.md, gets
// its own description).
const fgdSchedulerProfile = "FGD"

// tetrisSchedulerProfile is the same thing for the Tetris run (units/U06.md), added as
// this command's second run alongside FGD.
const tetrisSchedulerProfile = "Tetris"

// schedulerName is the kube-scheduler profile name every input version's Pods ask for
// (scenarios/clusterdata's buildJobBase passes this same name as its Pods'
// schedulerName), so the FGD profile (fgd.SchedulerOptions) must claim it too, or
// kube-scheduler would leave every Pod waiting for a profile that never answers.
const schedulerName = "default-scheduler"

func main() {
	os.Exit(run(os.Args[1:], os.Stderr, nil, nil))
}

// run parses args in the same shape as the real command line, builds one
// input version from the openb CSVs, and runs it the requested number of
// iterations. recordWriterFactory and referenceCommitProvider are injected
// so tests can pass Fakes for where the record is written and for
// reference's own commit (experiment1-pilot's units/U03.md Implementation Decisions: "コマンドの
// アダプターは、記録の書き出し先と、reference のコミットを取るものを外から
// 受け取る"); nil selects their real implementations.
func run(
	args []string, stderr io.Writer,
	recordWriterFactory evaluator.RecordWriterFactory,
	referenceCommitProvider func() (string, error),
) int {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(stderr)

	nodesPath := fs.String("nodes", ".cache/clusterdata/openb_node_list_all_node.csv", "openb node list CSV")
	podsPath := fs.String("pods", ".cache/clusterdata/openb_pod_list_default.csv", "openb pod list CSV")
	seed := fs.Int64("seed", 1, "seed for choosing which nodes of each shape to keep, and for ordering pods")
	nodeShrinkRatio := fs.Float64("shrink", 0.05, "fraction of each node shape to keep (every shape keeps at least one node)")
	targetRho := fs.Float64("rho", 1.0, "target rho the submission intervals are scaled to reach")
	iterations := fs.Int("iterations", 1, "number of times to repeat the run")
	outDir := fs.String("out", "records", "directory each run's transition record is written to")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	// ±Inf and NaN are rejected even though strconv.ParseFloat (which the
	// flag package uses) accepts them: clusterdata.BuildInputVersion only
	// rejects NaN and non-positive values, so +Inf would reach
	// definition.NewScenario by way of scenarioID and make it panic on an ID
	// containing "+Inf".
	if math.IsNaN(*targetRho) || math.IsInf(*targetRho, 0) {
		fmt.Fprintf(stderr, "run: --rho must be a finite number, got %v\n", *targetRho)
		return 2
	}

	if *iterations < 1 {
		fmt.Fprintf(stderr, "run: --iterations must be at least 1, got %d\n", *iterations)
		return 2
	}

	nodesCSV, err := os.ReadFile(*nodesPath)
	if err != nil {
		fmt.Fprintf(stderr, "run: %v\n", err)
		return 1
	}
	podsCSV, err := os.ReadFile(*podsPath)
	if err != nil {
		fmt.Fprintf(stderr, "run: %v\n", err)
		return 1
	}

	commitProvider := referenceCommitProvider
	if commitProvider == nil {
		commitProvider = referenceCommit
	}
	refCommit, err := commitProvider()
	if err != nil {
		fmt.Fprintf(stderr, "run: failed to get reference commit: %v\n", err)
		return 1
	}
	// The pods CSV's file name (minus extension) is treated as the trace's
	// version (e.g. "openb_pod_list_default"), so it must name the openb
	// trace this command only supports; a CSV from another trace would
	// otherwise make the record's header lie about which trace it ran.
	traceVersion := strings.TrimSuffix(filepath.Base(*podsPath), ".csv")
	if !strings.HasPrefix(traceVersion, traceName) {
		fmt.Fprintf(stderr, "run: --pods file name %q does not start with the %s trace name; this command only supports the %s trace\n", traceVersion, traceName, traceName)
		return 2
	}

	// openb's node list covers every node, GPU or not. spec.md's decision 8
	// and units/U02.md build input versions from the GPU-only subset of it
	// (1213 of 1523 nodes), so filter it before BuildInputVersion sees it,
	// the same way cmd/buildinput does: both commands must build the same
	// cluster out of the same flags.
	gpuNodes, err := clusterdata.FilterGPUNodes(strings.NewReader(string(nodesCSV)))
	if err != nil {
		fmt.Fprintf(stderr, "run: %v\n", err)
		return 1
	}

	events, _, err := clusterdata.BuildInputVersion(
		gpuNodes, strings.NewReader(string(podsCSV)), *seed, *targetRho, *nodeShrinkRatio,
	)
	if err != nil {
		fmt.Fprintf(stderr, "run: %v\n", err)
		return 1
	}

	identity := definition.RunIdentity{
		TraceName:        traceName,
		TraceVersion:     traceVersion,
		ReferenceCommit:  refCommit,
		InputSeed:        strconv.FormatInt(*seed, 10),
		Rho:              *targetRho,
		SchedulerProfile: fgdSchedulerProfile,
	}

	// evaluator.WithRecordWriterFactory takes priority over
	// WithRecordOutputDir (cmd/evaluator/evaluator.go's
	// resolvedRecordWriterFactory), so WithRecordOutputDir can always be set
	// and only overridden by a test's Fake factory.
	cfgOpts := []evaluator.ConfigOption{evaluator.WithRecordOutputDir(*outDir)}
	if recordWriterFactory != nil {
		cfgOpts = append(cfgOpts, evaluator.WithRecordWriterFactory(recordWriterFactory))
	}

	// FGD's arrival task distribution (units/U05.md "到着するタスクの分布は、
	// 入力の版の Pod の一覧から、実行の前に 1 回だけ求める") is built once from
	// this input version's own Pods, shared by every iteration's scheduler
	// (fgd.SchedulerOptions' registry constructs a fresh plugin instance per run,
	// definition.KubeSchedulerSpec's own doc comment on Registry: "実行ごとに
	// スケジューラが作り直される", but all of them consult the same distribution).
	requests, err := gpuRequestsFromEvents(events)
	if err != nil {
		fmt.Fprintf(stderr, "run: %v\n", err)
		return 1
	}
	dist := fgd.BuildDistribution(requests)
	registry, schedOpts, err := fgd.SchedulerOptions(schedulerName, dist)
	if err != nil {
		fmt.Fprintf(stderr, "run: %v\n", err)
		return 1
	}

	fgdScenario := evaluator.WithScenario(scenarioID(*targetRho), *iterations, eventsGenerator(events), registry, identity, schedOpts...)
	if code := runOneScheduler(fgdSchedulerProfile, cfgOpts, fgdScenario, stderr); code != 0 {
		return code
	}

	// Tetris (units/U06.md): the same input version's second run, with a
	// RunIdentity that differs only in SchedulerProfile, so the two runs'
	// records are otherwise identical in shape (units/U06.md's scenario 2
	// "同じ形の記録が2つ残る").
	tetrisIdentity := identity
	tetrisIdentity.SchedulerProfile = tetrisSchedulerProfile
	tetrisScenario := evaluator.WithCustomSchedulerScenario(scenarioID(*targetRho), *iterations, eventsGenerator(events), tetris.New, tetrisIdentity)
	return runOneScheduler(tetrisSchedulerProfile, cfgOpts, tetrisScenario, stderr)
}

// runOneScheduler builds one evaluator for scenario (either FGD's kube-scheduler-based
// scenario or Tetris's custom-scheduler one, units/U06.md) and runs it once, printing
// how long the run took under profile's name (units/U05.md "1 本ごとにかかった時間を
// 表示する": each of the command's runs prints its own line, so a larger experiment's
// per-scheduler cost can still be estimated once there are two of them).
func runOneScheduler(profile string, cfgOpts []evaluator.ConfigOption, scenario definition.Scenario, stderr io.Writer) int {
	eval, err := evaluator.New(
		evaluator.WithConfig(
			consts.UserID, consts.KubeconfigPath, consts.EtcdPrefix, consts.EtcdURL,
			false, // disable externalMode
			consts.SlogLevel,
			cfgOpts...,
		),
		evaluator.WithMetricStores(),
		scenario,
	)
	if err != nil {
		fmt.Fprintf(stderr, "run: %v\n", err)
		return 1
	}

	start := time.Now()
	code := eval.Run(context.Background())
	fmt.Fprintf(stderr, "run: %s took %s\n", profile, time.Since(start))
	return code
}

// gpuRequestsFromEvents reads every Pod this input version submits as an
// fgd.Request, out of the Create events whose Object is a Pod's ReplicaSet
// (scenarios/clusterdata's buildInputVersionJob: one ReplicaSet per Pod, replicas 1).
// Node events (the input version's other kind) carry no such Request and are skipped.
// clusterdata.BuildInputVersion writes the GPU annotations it reads here itself
// (fmt.Sprintf("%d", ...)), so a malformed one is this command's own bug, not bad
// input to recover from; it fails the whole run rather than silently treating the Pod
// as asking for no GPU.
func gpuRequestsFromEvents(events []definition.Event) ([]fgd.Request, error) {
	var requests []fgd.Request
	for _, e := range events {
		rs, ok := e.Object().(*appsv1.ReplicaSet)
		if !ok {
			continue
		}
		req, err := fgd.RequestFromAnnotations(rs.Spec.Template.Spec.Containers, rs.Spec.Template.Annotations)
		if err != nil {
			return nil, fmt.Errorf("gpuRequestsFromEvents: pod %s: %w", rs.Name, err)
		}
		requests = append(requests, req)
	}
	return requests, nil
}

// eventsGenerator adapts a precomputed event slice (clusterdata.BuildInputVersion's
// result) to the generator function shape evaluator.WithScenario expects.
func eventsGenerator(events []definition.Event) func(chan<- definition.Event) {
	return func(ch chan<- definition.Event) {
		for _, e := range events {
			ch <- e
		}
	}
}

// scenarioID builds a scenario ID unique to one target rho.
// definition.NewScenario requires an ID matching ^[a-zA-Z][a-zA-Z0-9-]*$, so
// rho's decimal point is replaced with "p" (and a leading minus, which rho
// never has in practice, with "neg" so the id still starts with a letter).
func scenarioID(rho float64) string {
	rhoLabel := strconv.FormatFloat(rho, 'f', -1, 64)
	rhoLabel = strings.ReplaceAll(rhoLabel, "-", "neg")
	rhoLabel = strings.ReplaceAll(rhoLabel, ".", "p")
	return fmt.Sprintf("rho%s", rhoLabel)
}

// referenceCommitFrom reports reference's own commit out of one build
// information value, when it carries one. found is false in a "go test"
// binary, which does not carry a vcs.revision even though nothing is wrong
// with the build info. When the build was made from a dirty working tree
// (vcs.modified), "-dirty" is appended so the record's header does not name
// a commit whose tree does not match what actually ran.
func referenceCommitFrom(info *debug.BuildInfo) (commit string, found bool) {
	var modified bool
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			commit, found = s.Value, true
		case "vcs.modified":
			modified = s.Value == "true"
		}
	}
	if !found {
		return "", false
	}
	if modified {
		commit += "-dirty"
	}
	return commit, true
}

// referenceCommitFromGit reports reference's own commit out of git's own
// answers: "git rev-parse HEAD" for the commit, and "git status --porcelain"
// for whether the working tree is dirty, in which case "-dirty" is appended
// just as referenceCommitFrom does for a dirty build. Git is asked whenever
// build info carries no vcs.revision, which is the normal case for how this
// command is run ("go run ./cmd/run": only passing a package path to "go
// build" embeds vcs information), so this is the path that usually decides
// whether the record's header names a dirty tree.
func referenceCommitFromGit(revParseOut, statusOut string) string {
	commit := strings.TrimSpace(revParseOut)
	if strings.TrimSpace(statusOut) != "" {
		commit += "-dirty"
	}
	return commit
}

// referenceCommit returns reference's own commit, the same way
// record.EvaluatorCommit does for the evaluator module: build info's
// vcs.revision when available, falling back to asking git directly when it
// is not. Only passing a package path to "go build" embeds vcs information,
// so the git fallback is the path this command takes when run the normal
// way, with "go run ./cmd/run"; a "go test" binary of this package takes it
// too.
func referenceCommit() (string, error) {
	if info, ok := debug.ReadBuildInfo(); ok {
		if commit, found := referenceCommitFrom(info); found {
			return commit, nil
		}
	}
	out, err := exec.Command("git", "rev-parse", "HEAD").Output()
	if err != nil {
		return "", fmt.Errorf("build info has no usable vcs.revision, and git rev-parse HEAD failed: %w", err)
	}
	// Asked separately because "git rev-parse HEAD" says nothing about
	// uncommitted changes; failing here instead of assuming a clean tree,
	// since a record naming a commit without "-dirty" is a claim about which
	// tree actually ran.
	status, err := exec.Command("git", "status", "--porcelain").Output()
	if err != nil {
		return "", fmt.Errorf("git rev-parse HEAD succeeded, but git status --porcelain failed, so whether the tree is dirty is unknown: %w", err)
	}
	return referenceCommitFromGit(string(out), string(status)), nil
}
