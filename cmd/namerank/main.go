// Command namerank reads one scheduler's transition record and writes where the node it
// chose for each placement stood in the name order of the nodes the Pod fitted on.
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

func run(args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("namerank", flag.ContinueOnError)
	fs.SetOutput(stderr)
	recordPath := fs.String("record", "", "path to one scheduler's transition record (JSONL)")
	outputPath := fs.String("output", "", "path to write the rank summary to, as CSV")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *recordPath == "" || *outputPath == "" {
		fmt.Fprintf(stderr, "namerank: --record and --output are required\n")
		return 2
	}

	recordText, err := os.ReadFile(*recordPath)
	if err != nil {
		fmt.Fprintf(stderr, "namerank: %v\n", err)
		return 1
	}
	ranks, err := placementRanks(string(recordText))
	if err != nil {
		fmt.Fprintf(stderr, "namerank: %s: %v\n", *recordPath, err)
		return 1
	}
	if err := writeSummaryCSV(*outputPath, ranks); err != nil {
		fmt.Fprintf(stderr, "namerank: %v\n", err)
		return 1
	}
	return 0
}

func writeSummaryCSV(path string, ranks []float64) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("failed to create the directory for %s: %w", path, err)
	}
	file, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("failed to create %s: %w", path, err)
	}
	defer file.Close()

	median, mean := summarize(ranks)
	w := csv.NewWriter(file)
	rows := [][]string{
		{"placements", "median_rank", "mean_rank"},
		{strconv.Itoa(len(ranks)), median, mean},
	}
	if err := w.WriteAll(rows); err != nil {
		return fmt.Errorf("failed to write %s: %w", path, err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("failed to close %s: %w", path, err)
	}
	return nil
}
