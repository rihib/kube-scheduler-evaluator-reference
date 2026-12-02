// Command buildinput builds the fgd-tetris experiment's input from the openb
// trace and prints a summary of it, so a researcher can check the result of a
// seed and target rho before running the experiment.
package main

import (
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/pfnet/kube-scheduler-evaluator-reference/experiments/fgd-tetris/scenario"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run parses args in the same shape as the real command line, builds the
// input version, and writes its summary to stdout (or an error to stderr).
// It returns the process exit code. It is a thin adapter: all the judgment
// about what the input is lives in scenario.Build.
func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("buildinput", flag.ContinueOnError)
	fs.SetOutput(stderr)

	nodesPath := fs.String("nodes", ".cache/clusterdata/openb_node_list_all_node.csv", "openb node list CSV")
	podsPath := fs.String("pods", ".cache/clusterdata/openb_pod_list_default.csv", "openb pod list CSV")
	seed := fs.Int64("seed", 1, "seed for choosing which nodes of each shape to keep, and for ordering pods")
	targetRho := fs.Float64("rho", 1.0, "target rho the submission intervals are scaled to reach")
	nodeShrinkRatio := fs.Float64("shrink", 0.05, "fraction of each node shape to keep (every shape keeps at least one node)")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	nodesFile, err := os.Open(*nodesPath)
	if err != nil {
		fmt.Fprintf(stderr, "buildinput: %v\n", err)
		return 1
	}
	defer nodesFile.Close()

	podsFile, err := os.Open(*podsPath)
	if err != nil {
		fmt.Fprintf(stderr, "buildinput: %v\n", err)
		return 1
	}
	defer podsFile.Close()

	_, summary, err := scenario.Build(nodesFile, podsFile, *seed, *targetRho, *nodeShrinkRatio)
	if err != nil {
		fmt.Fprintf(stderr, "buildinput: %v\n", err)
		return 1
	}

	fmt.Fprintf(stdout, "selected nodes: %d\n", summary.SelectedNodeCount)
	for _, shape := range summary.NodeShapes {
		fmt.Fprintf(stdout, "  gpu=%d model=%q cpu=%dm memory=%dMi: %d\n", shape.GPUCount, shape.Model, shape.CPUMilli, shape.MemoryMiB, shape.Count)
	}
	fmt.Fprintf(stdout, "used pods:       %d\n", summary.UsedPodCount)
	fmt.Fprintf(stdout, "excluded pending: %d\n", summary.ExcludedPendingPodCount)
	fmt.Fprintf(stdout, "failed pods:     %d\n", summary.FailedPodCount)
	fmt.Fprintf(stdout, "multiplier:      %.6f\n", summary.Multiplier)
	fmt.Fprintf(stdout, "submission period: %s\n", summary.SubmissionPeriod)
	fmt.Fprintf(stdout, "rho (before): cpu=%.6f memory=%.6f gpu=%.6f max=%.6f\n",
		summary.RhoBeforeScaling.CPUMilli, summary.RhoBeforeScaling.MemoryMiB, summary.RhoBeforeScaling.GPU, summary.RhoBeforeScaling.Max())
	fmt.Fprintf(stdout, "rho (after):  cpu=%.6f memory=%.6f gpu=%.6f max=%.6f\n",
		summary.RhoAfterScaling.CPUMilli, summary.RhoAfterScaling.MemoryMiB, summary.RhoAfterScaling.GPU, summary.RhoAfterScaling.Max())
	return 0
}
