package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
)

type recordMatch struct {
	Compared      int    `json:"compared"`
	Matched       int    `json:"matched"`
	FirstMismatch string `json:"first_mismatch"`
}

func onlyRecord(dir string) (string, error) {
	records, err := filepath.Glob(filepath.Join(dir, "*.jsonl"))
	if err != nil {
		return "", err
	}
	if len(records) != 1 {
		return "", fmt.Errorf("%s has %d records, want exactly 1", dir, len(records))
	}
	return records[0], nil
}

func (f *seedFlags) compareRecords(ctx context.Context, starter processStarter, stdout io.Writer) error {
	evaluatorDir := filepath.Join(f.outDir, "compare", "evaluator")
	originalDir := filepath.Join(f.outDir, "compare", "original")
	var profiles []string
	for _, s := range seedSchedulers() {
		if s.fork {
			continue
		}
		profiles = append(profiles, s.profile)
		for dir, recordsDir := range map[string]string{evaluatorDir: f.evaluatorRecordsDir(s), originalDir: f.convertedRecordsDir(s)} {
			record, err := onlyRecord(recordsDir)
			if err != nil {
				return err
			}
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return err
			}
			if err := os.Symlink(record, filepath.Join(dir, s.profile+".jsonl")); err != nil {
				return err
			}
		}
	}
	output := filepath.Join(f.outDir, "compare.txt")
	runErr := starter.Run(ctx, command{
		Path:       filepath.Join(f.binDir, "xc"),
		Args:       []string{"compare", "--evaluator-dir=" + evaluatorDir, "--original-dir=" + originalDir},
		StdoutPath: output,
	})
	text, err := os.ReadFile(output)
	if err != nil {
		return errors.Join(runErr, err)
	}
	matches, err := parseCompareOutput(string(text), profiles)
	if err != nil {
		return fmt.Errorf("compare: %w", errors.Join(runErr, err))
	}
	if runErr != nil && !anyMismatch(matches) {
		return fmt.Errorf("compare: %w", runErr)
	}
	encoded, err := json.MarshalIndent(matches, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(f.outDir, "record-match.json"), append(encoded, '\n'), 0o644); err != nil {
		return err
	}
	_, err = stdout.Write(text)
	return err
}

func anyMismatch(matches map[string]recordMatch) bool {
	for _, m := range matches {
		if m.Matched != m.Compared {
			return true
		}
	}
	return false
}

func parseCompareOutput(text string, profiles []string) (map[string]recordMatch, error) {
	matches := map[string]recordMatch{}
	for _, profile := range profiles {
		summary := regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(profile) + `: compared (\d+) records, (\d+) matched$`).FindStringSubmatch(text)
		if summary == nil {
			return nil, fmt.Errorf("the output has no summary of %s", profile)
		}
		compared, _ := strconv.Atoi(summary[1])
		matched, _ := strconv.Atoi(summary[2])
		match := recordMatch{Compared: compared, Matched: matched}
		if first := regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(profile) + `: first mismatch: (.*)$`).FindStringSubmatch(text); first != nil {
			match.FirstMismatch = first[1]
		}
		matches[profile] = match
	}
	return matches, nil
}
