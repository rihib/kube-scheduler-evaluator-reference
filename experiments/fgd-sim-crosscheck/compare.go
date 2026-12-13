package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"

	"github.com/pfnet/kube-scheduler-evaluator-reference/experiments/fgd-sim-crosscheck/compare"
)

func runCompare(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("fgd-sim-crosscheck compare", flag.ContinueOnError)
	fs.SetOutput(stderr)
	evaluatorDir := fs.String("evaluator-dir", "", "directory of the evaluator's records")
	originalDir := fs.String("original-dir", "", "directory of the converted original simulator's records")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *evaluatorDir == "" || *originalDir == "" {
		fmt.Fprintln(stderr, "compare: --evaluator-dir and --original-dir are required")
		return 2
	}
	evaluator, err := readRecords(*evaluatorDir)
	if err != nil {
		fmt.Fprintf(stderr, "compare: %v\n", err)
		return 1
	}
	originals, err := readRecords(*originalDir)
	if err != nil {
		fmt.Fprintf(stderr, "compare: %v\n", err)
		return 1
	}

	profiles := map[string]bool{}
	for p := range evaluator {
		profiles[p] = true
	}
	for p := range originals {
		profiles[p] = true
	}
	names := make([]string, 0, len(profiles))
	for p := range profiles {
		names = append(names, p)
	}
	sort.Strings(names)

	code := 0
	for _, profile := range names {
		e, eok := evaluator[profile]
		o, ook := originals[profile]
		if !eok || !ook {
			fmt.Fprintf(stderr, "compare: %s has a record in only one of %s and %s\n", profile, *evaluatorDir, *originalDir)
			code = 1
			continue
		}
		res := compare.Compare(e, o)
		fmt.Fprintf(stdout, "%s: compared %d records, %d matched\n", profile, res.Compared, res.Matched)
		if res.Matched != res.Compared {
			fmt.Fprintf(stdout, "%s: first mismatch: %s\n", profile, res.First)
			code = 1
		}
	}
	return code
}

func readRecords(dir string) (map[string]compare.Record, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*.jsonl"))
	if err != nil {
		return nil, err
	}
	if len(paths) == 0 {
		return nil, fmt.Errorf("%s has no *.jsonl record", dir)
	}
	records := map[string]compare.Record{}
	for _, path := range paths {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		rec, err := compare.Parse(f)
		f.Close()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		if _, dup := records[rec.Profile]; dup {
			return nil, fmt.Errorf("%s: more than one record of scheduler %s in %s", path, rec.Profile, dir)
		}
		records[rec.Profile] = rec
	}
	return records, nil
}
