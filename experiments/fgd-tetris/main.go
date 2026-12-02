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
	"strconv"
	"strings"

	"github.com/pfnet/kube-scheduler-evaluator-reference/experiments/fgd-tetris/scenario"
	"github.com/pfnet/kube-scheduler-evaluator-reference/runner"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
	"github.com/pfnet/kube-scheduler-evaluator/cmd/evaluator"
)

// traceName is the prefix every --pods file name must start with. It is only used to
// refuse a pod list of another trace at the entry point; it is not written to the record.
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
	// flag package uses) accepts them: scenario.Build only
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

	// The pods CSV's file name (minus extension, e.g. "openb_pod_list_default") is
	// the input's identifier in the record. This command only supports the openb
	// trace, so a file name that does not start with traceName is refused instead of
	// being recorded as the identifier of an input of another trace.
	inputID := clusterdata.InputID(*podsPath)
	if !strings.HasPrefix(inputID, traceName) {
		fmt.Fprintf(stderr, "run: --pods file name %q does not start with the %s trace name; this command only supports the %s trace\n", inputID, traceName, traceName)
		return 2
	}

	events, _, err := scenario.Build(
		strings.NewReader(string(nodesCSV)), strings.NewReader(string(podsCSV)), *seed, *targetRho, *nodeShrinkRatio,
	)
	if err != nil {
		fmt.Fprintf(stderr, "run: %v\n", err)
		return 1
	}

	return runner.Run(context.Background(), runner.Params{
		Scenario:            runner.Scenario{Name: scenarioName(*targetRho), Events: events},
		Schedulers:          runner.ParseSchedulers(*schedulers),
		Iterations:          *iterations,
		OutDir:              *outDir,
		Identity:            scenario.Identity(inputID, *seed, *targetRho, *nodeShrinkRatio),
		Adapters:            []adapter.Adapter{alibaba.Adapter{}},
		MetricsURL:          *metricsURL,
		RecordWriterFactory: recordWriterFactory,
		ReferenceCommit:     referenceCommitProvider,
		Stderr:              stderr,
	})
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
