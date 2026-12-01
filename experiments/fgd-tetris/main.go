// Command fgd-tetris builds one openb input version and runs it through the evaluator
// once for each scheduler named by --schedulers (FGD and Tetris by default, in that
// order). Each run writes a transition record whose header identifies the input
// version and which scheduler produced it, and prints how long the run took.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/pfnet/kube-scheduler-evaluator-reference/runner"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
	"github.com/pfnet/kube-scheduler-evaluator/cmd/evaluator"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

// traceName identifies the input trace in the transition record's header. This
// command only runs against the openb trace.
const traceName = "openb"

func main() {
	os.Exit(run(os.Args[1:], os.Stderr, nil, nil))
}

// run parses args in the same shape as the real command line, builds one input
// version from the openb CSVs, and runs it with each named scheduler.
// recordWriterFactory and referenceCommitProvider are injected so tests can pass Fakes
// for where the record is written and for reference's own commit; nil selects their
// real implementations.
func run(
	args []string, stderr io.Writer,
	recordWriterFactory evaluator.RecordWriterFactory,
	referenceCommitProvider func() (string, error),
) int {
	fs := flag.NewFlagSet("fgd-tetris", flag.ContinueOnError)
	fs.SetOutput(stderr)

	nodesPath := fs.String("nodes", ".cache/clusterdata/openb_node_list_all_node.csv", "openb node list CSV")
	podsPath := fs.String("pods", ".cache/clusterdata/openb_pod_list_default.csv", "openb pod list CSV")
	seed := fs.Int64("seed", 1, "seed for choosing which nodes of each shape to keep, and for ordering pods")
	nodeShrinkRatio := fs.Float64("shrink", 0.05, "fraction of each node shape to keep (every shape keeps at least one node)")
	targetRho := fs.Float64("rho", 1.0, "target rho the submission intervals are scaled to reach")
	iterations := fs.Int("iterations", 1, "number of times to repeat the run")
	schedulers := fs.String("schedulers", "fgd,tetris", "comma-separated names of the schedulers to run, in order")
	outDir := fs.String("out", "records", "directory each run's transition record is written to")
	metricsURL := fs.String("metrics-url", "", "where to send metrics (empty: none are sent)")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	// ±Inf and NaN are rejected even though strconv.ParseFloat (which the
	// flag package uses) accepts them: clusterdata.BuildInputVersion only
	// rejects NaN and non-positive values, so +Inf would reach
	// definition.NewScenario by way of the scenario ID and make it panic on an ID
	// containing "+Inf".
	if math.IsNaN(*targetRho) || math.IsInf(*targetRho, 0) {
		fmt.Fprintf(stderr, "run: --rho must be a finite number, got %v\n", *targetRho)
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

	// The pods CSV's file name (minus extension) is treated as the trace's
	// version (e.g. "openb_pod_list_default"), so it must name the openb
	// trace this command only supports; a CSV from another trace would
	// otherwise make the record's header lie about which trace it ran.
	traceVersion := strings.TrimSuffix(filepath.Base(*podsPath), ".csv")
	if !strings.HasPrefix(traceVersion, traceName) {
		fmt.Fprintf(stderr, "run: --pods file name %q does not start with the %s trace name; this command only supports the %s trace\n", traceVersion, traceName, traceName)
		return 2
	}

	// openb's node list covers every node, GPU or not. The input versions are built
	// from the GPU-only subset of it, so filter it before BuildInputVersion sees it,
	// the same way cmd/buildinput does: both commands must build the same cluster out
	// of the same flags.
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

	return runner.Run(context.Background(), runner.Params{
		Scenario:   runner.Scenario{Name: scenarioName(*targetRho), Events: events},
		Schedulers: splitNames(*schedulers),
		Iterations: *iterations,
		OutDir:     *outDir,
		Identity: definition.RunIdentity{
			TraceName:    traceName,
			TraceVersion: traceVersion,
			InputSeed:    strconv.FormatInt(*seed, 10),
			Rho:          *targetRho,
		},
		MetricsURL:          *metricsURL,
		RecordWriterFactory: recordWriterFactory,
		ReferenceCommit:     referenceCommitProvider,
		Stderr:              stderr,
	})
}

// splitNames splits a comma-separated list, trimming blanks and dropping empty names.
func splitNames(list string) []string {
	var names []string
	for _, n := range strings.Split(list, ",") {
		if n = strings.TrimSpace(n); n != "" {
			names = append(names, n)
		}
	}
	return names
}

// scenarioName builds a scenario name unique to one target rho.
// definition.NewScenario requires an ID matching ^[a-zA-Z][a-zA-Z0-9-]*$, so
// rho's decimal point is replaced with "p" (and a leading minus, which rho
// never has in practice, with "neg" so the name still has only allowed characters).
func scenarioName(rho float64) string {
	rhoLabel := strconv.FormatFloat(rho, 'f', -1, 64)
	rhoLabel = strings.ReplaceAll(rhoLabel, "-", "neg")
	rhoLabel = strings.ReplaceAll(rhoLabel, ".", "p")
	return fmt.Sprintf("fgd-tetris-rho%s", rhoLabel)
}
