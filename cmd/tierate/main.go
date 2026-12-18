// Command tierate reads the log of one run of a kube-scheduler that logged the score each
// plugin gave each node (klog verbosity 10), and writes how often the highest score was
// shared by more than one node.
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
	fs := flag.NewFlagSet("tierate", flag.ContinueOnError)
	fs.SetOutput(stderr)
	logPath := fs.String("log", "", "path to the kube-scheduler's log of one run")
	scorer := fs.String("scorer", "", "name of the score plugin that is the scheduler's own, as the log names it")
	outputPath := fs.String("output", "", "path to write the counts to, as CSV")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	if *logPath == "" || *scorer == "" || *outputPath == "" {
		fmt.Fprintf(stderr, "tierate: --log, --scorer and --output are required\n")
		return 2
	}

	logFile, err := os.Open(*logPath)
	if err != nil {
		fmt.Fprintf(stderr, "tierate: %v\n", err)
		return 1
	}
	defer logFile.Close()
	counts, err := countPlacements(logFile, *scorer)
	if err != nil {
		fmt.Fprintf(stderr, "tierate: %s: %v\n", *logPath, err)
		return 1
	}
	if err := writeCountsCSV(*outputPath, *scorer, counts); err != nil {
		fmt.Fprintf(stderr, "tierate: %v\n", err)
		return 1
	}
	return 0
}

func writeCountsCSV(path, scorer string, counts placementCounts) error {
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
	if err := w.Write([]string{"scorer", "placements", "single_candidate_placements", "tied_placements", "tie_rate", "median_top_scored_nodes"}); err != nil {
		return fmt.Errorf("failed to write header to %s: %w", path, err)
	}
	row := []string{
		scorer,
		strconv.Itoa(counts.placements),
		strconv.Itoa(counts.singleCandidate),
		strconv.Itoa(counts.tied),
		strconv.FormatFloat(counts.tieRate(), 'g', -1, 64),
		strconv.FormatFloat(counts.medianTopScoredNodes, 'g', -1, 64),
	}
	if err := w.Write(row); err != nil {
		return fmt.Errorf("failed to write a row to %s: %w", path, err)
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return fmt.Errorf("failed to flush %s: %w", path, err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("failed to close %s: %w", path, err)
	}
	return nil
}
