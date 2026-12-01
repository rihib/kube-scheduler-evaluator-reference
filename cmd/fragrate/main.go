// Command fragrate reads one scheduler's transition record and writes the time series of
// the fragmentation of its cluster, the free GPU share, and the GPU share requested by the
// Pods still waiting. It takes nothing but the record: the nodes, their GPU models and
// every task's request are all in it.
package main

import (
	"encoding/csv"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

// run parses args (--record and --output), replays the record, and writes its
// fragmentation time series to --output as CSV. It returns the exit code.
func run(args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("fragrate", flag.ContinueOnError)
	fs.SetOutput(stderr)
	recordPath := fs.String("record", "", "path to one scheduler's transition record (JSONL)")
	outputPath := fs.String("output", "", "path to write the fragmentation time series to, as CSV")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *recordPath == "" || *outputPath == "" {
		fmt.Fprintf(stderr, "fragrate: --record and --output are required\n")
		return 2
	}

	recordText, err := os.ReadFile(*recordPath)
	if err != nil {
		fmt.Fprintf(stderr, "fragrate: %v\n", err)
		return 1
	}
	rows, err := buildFragmentationSeries(string(recordText))
	if err != nil {
		fmt.Fprintf(stderr, "fragrate: %s: %v\n", *recordPath, err)
		return 1
	}
	if err := writeSeriesCSV(*outputPath, rows); err != nil {
		fmt.Fprintf(stderr, "fragrate: %v\n", err)
		return 1
	}
	return 0
}

// writeSeriesCSV writes rows as CSV to path, creating its parent directories if needed.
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
	// success, leaving a truncated series behind.
	if err := file.Close(); err != nil {
		return fmt.Errorf("failed to close %s: %w", path, err)
	}
	return nil
}
