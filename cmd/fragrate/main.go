package main

import (
	"encoding/csv"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

// run parses args in the same shape as experiments/fgd-tetris (the --nodes/--pods/--seed/
// --rho/--shrink flags that build the same input version a run already
// produced its --record from, units/U07.md "入力の版を渡す"), plus --record
// and --output, and writes --record's fragmentation time series to --output
// as CSV.
func run(args []string, stderr io.Writer) int {
	fs := parseFragrateFlags(args, stderr)
	if fs == nil {
		return 2
	}

	nodesCSV, err := os.ReadFile(fs.nodesPath)
	if err != nil {
		fmt.Fprintf(stderr, "fragrate: %v\n", err)
		return 1
	}
	podsCSV, err := os.ReadFile(fs.podsPath)
	if err != nil {
		fmt.Fprintf(stderr, "fragrate: %v\n", err)
		return 1
	}
	recordText, err := os.ReadFile(fs.recordPath)
	if err != nil {
		fmt.Fprintf(stderr, "fragrate: %v\n", err)
		return 1
	}

	gpuNodes, err := clusterdata.FilterGPUNodes(strings.NewReader(string(nodesCSV)))
	if err != nil {
		fmt.Fprintf(stderr, "fragrate: %v\n", err)
		return 1
	}
	events, _, err := clusterdata.BuildInputVersion(gpuNodes, strings.NewReader(string(podsCSV)), fs.seed, fs.rho, fs.shrink)
	if err != nil {
		fmt.Fprintf(stderr, "fragrate: %v\n", err)
		return 1
	}
	requests, err := fgd.RequestsFromEvents(events)
	if err != nil {
		fmt.Fprintf(stderr, "fragrate: %v\n", err)
		return 1
	}

	expectedNodes, err := expectedNodesFromEvents(events)
	if err != nil {
		fmt.Fprintf(stderr, "fragrate: %v\n", err)
		return 1
	}

	// traceVersion is derived from --pods the same way experiments/fgd-tetris derives it for
	// the record's own header (experiments/fgd-tetris/main.go), so the two sides compare
	// the same string.
	traceVersion := strings.TrimSuffix(filepath.Base(fs.podsPath), ".csv")
	expected := expectedInput{
		InputSeed:    strconv.FormatInt(fs.seed, 10),
		Rho:          fs.rho,
		TraceVersion: traceVersion,
		Nodes:        expectedNodes,
	}

	rows, err := buildFragmentationSeries(string(recordText), requests, expected)
	if err != nil {
		fmt.Fprintf(stderr, "fragrate: %v\n", err)
		return 1
	}

	if err := writeSeriesCSV(fs.outputPath, rows); err != nil {
		fmt.Fprintf(stderr, "fragrate: %v\n", err)
		return 1
	}
	return 0
}

type fragrateFlags struct {
	nodesPath, podsPath, recordPath, outputPath string
	seed                                        int64
	rho, shrink                                 float64
}

// parseFragrateFlags parses args and validates them, returning the parsed
// *fragrateFlags or nil on any failure (round1 review, maintainability nits:
// renamed from flagSetWithArgs, which read as if it returned a *flag.FlagSet).
func parseFragrateFlags(args []string, stderr io.Writer) *fragrateFlags {
	fs := flag.NewFlagSet("fragrate", flag.ContinueOnError)
	fs.SetOutput(stderr)
	nodesPath := fs.String("nodes", ".cache/clusterdata/openb_node_list_all_node.csv", "openb node list CSV (the same one --record's run used)")
	podsPath := fs.String("pods", ".cache/clusterdata/openb_pod_list_default.csv", "openb pod list CSV (the same one --record's run used)")
	seed := fs.Int64("seed", 1, "the seed --record's run used")
	rho := fs.Float64("rho", 1.0, "the target rho --record's run used")
	shrink := fs.Float64("shrink", 0.05, "the node shrink ratio --record's run used")
	recordPath := fs.String("record", "", "path to one scheduler's transition record (JSONL)")
	outputPath := fs.String("output", "", "path to write the fragmentation time series to, as CSV")
	if err := fs.Parse(args); err != nil {
		return nil
	}
	if *recordPath == "" || *outputPath == "" {
		fmt.Fprintf(stderr, "fragrate: --record and --output are required\n")
		return nil
	}
	return &fragrateFlags{
		nodesPath: *nodesPath, podsPath: *podsPath, recordPath: *recordPath, outputPath: *outputPath,
		seed: *seed, rho: *rho, shrink: *shrink,
	}
}

// writeSeriesCSV writes rows as CSV to path, creating its parent directories
// if needed (units/U07.md: the command's own output directory may not exist
// yet).
func writeSeriesCSV(path string, rows []seriesRow) error {
	if dir := filepath.Dir(path); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("failed to create the directory for %s: %w", path, err)
		}
	}
	file, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("failed to create %s: %w", path, err)
	}
	defer file.Close()

	w := csv.NewWriter(file)
	if err := w.Write([]string{"time", "fragmentation_amount_milli", "gpu_free_milli", "pending_gpu_request_milli"}); err != nil {
		return fmt.Errorf("failed to write header to %s: %w", path, err)
	}
	for _, row := range rows {
		record := []string{
			row.Time,
			strconv.FormatInt(row.FragmentationAmountMilli, 10),
			strconv.FormatInt(row.GPUFreeMilli, 10),
			strconv.FormatInt(row.PendingGPURequestMilli, 10),
		}
		if err := w.Write(record); err != nil {
			return fmt.Errorf("failed to write a row to %s: %w", path, err)
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return fmt.Errorf("failed to flush %s: %w", path, err)
	}
	// Close explicitly as well as via defer: a buffered write that only fails
	// at close (a full disk, for instance) would otherwise be reported as a
	// success, leaving a truncated series behind (cmd/buildinput's
	// writeInputVersion does the same).
	if err := file.Close(); err != nil {
		return fmt.Errorf("failed to close %s: %w", path, err)
	}
	return nil
}
