package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const scorer = "BestFitScore"

type logBuilder struct {
	lines []string
}

func (l *logBuilder) attempt(pod string) *logBuilder {
	l.lines = append(l.lines, fmt.Sprintf(`I1219 04:57:09.849400   19460 schedule_one.go:99] "Attempting to schedule pod" pod=%q`, "ns/"+pod))
	return l
}

func (l *logBuilder) scored(pod, plugin, node string, score int) *logBuilder {
	l.lines = append(l.lines, fmt.Sprintf(`I1219 04:57:09.849516   19460 schedule_one.go:794] "Plugin scored node for pod" pod=%q plugin=%q node=%q score=%d`, "ns/"+pod, plugin, node, score))
	return l
}

func (l *logBuilder) finalScore(pod, node string, score int) *logBuilder {
	l.lines = append(l.lines, fmt.Sprintf(`I1219 04:57:09.849605   19460 schedule_one.go:861] "Calculated node's final score for pod" pod=%q node=%q score=%d`, "ns/"+pod, node, score))
	return l
}

func (l *logBuilder) bound(pod, node string, feasible int) *logBuilder {
	l.lines = append(l.lines, fmt.Sprintf(`I1219 04:57:09.849973   19460 schedule_one.go:325] "Successfully bound pod to node" pod=%q node=%q evaluatedNodes=5 feasibleNodes=%d`, "ns/"+pod, node, feasible))
	return l
}

func (l *logBuilder) raw(line string) *logBuilder {
	l.lines = append(l.lines, line)
	return l
}

func (l *logBuilder) text() string { return strings.Join(l.lines, "\n") + "\n" }

func writeTempFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("failed to write %s: %v", path, err)
	}
	return path
}

func runTierate(t *testing.T, log string) (code int, stderr string, row map[string]string) {
	t.Helper()
	logPath := writeTempFile(t, "kube-scheduler.log", log)
	outputPath := filepath.Join(t.TempDir(), "out", "ties.csv")

	var errBuf bytes.Buffer
	code = run([]string{"--log=" + logPath, "--scorer=" + scorer, "--output=" + outputPath}, &errBuf)
	content, err := os.ReadFile(outputPath)
	if err != nil {
		return code, errBuf.String(), nil
	}
	lines := strings.Split(strings.TrimRight(string(content), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("output = %q, want a header and one row", content)
	}
	row = map[string]string{}
	header, values := strings.Split(lines[0], ","), strings.Split(lines[1], ",")
	for i, name := range header {
		row[name] = values[i]
	}
	return code, errBuf.String(), row
}

func requireCounts(t *testing.T, code int, stderr string, row map[string]string, want map[string]string) {
	t.Helper()
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	if row == nil {
		t.Fatalf("no output was written")
	}
	for name, value := range want {
		if row[name] != value {
			t.Errorf("%s = %q, want %q (row: %v)", name, row[name], value, row)
		}
	}
}

func TestRun_APlacementWhoseHighestScoreOneNodeHadIsCountedAsNotTied(t *testing.T) {
	log := (&logBuilder{}).
		scored("p1", scorer, "n1", 10).scored("p1", scorer, "n2", 8).scored("p1", scorer, "n3", 5).
		bound("p1", "n1", 3)

	code, stderr, row := runTierate(t, log.text())

	requireCounts(t, code, stderr, row, map[string]string{
		"scorer": scorer, "placements": "1", "single_candidate_placements": "0",
		"tied_placements": "0", "tie_rate": "0", "median_top_scored_nodes": "1",
	})
}

func TestRun_APlacementWhoseHighestScoreTwoNodesSharedIsCountedAsTiedWithTwoTopScoredNodes(t *testing.T) {
	log := (&logBuilder{}).
		scored("p1", scorer, "n1", 10).scored("p1", scorer, "n2", 10).scored("p1", scorer, "n3", 5).
		bound("p1", "n1", 3)

	code, stderr, row := runTierate(t, log.text())

	requireCounts(t, code, stderr, row, map[string]string{
		"placements": "1", "tied_placements": "1", "tie_rate": "1", "median_top_scored_nodes": "2",
	})
}

func TestRun_ANodeScoreOfAnotherPluginThatBreaksTheTieAndTheTotalScoreDoNotMakeAPlacementNotTied(t *testing.T) {
	log := (&logBuilder{}).
		scored("p1", scorer, "n1", 10).scored("p1", scorer, "n2", 10).scored("p1", scorer, "n3", 5).
		scored("p1", "TieBreakRankHigh", "n1", 0).scored("p1", "TieBreakRankHigh", "n2", 1).scored("p1", "TieBreakRankHigh", "n3", 2).
		finalScore("p1", "n1", 1000000).finalScore("p1", "n2", 1000001).finalScore("p1", "n3", 500002).
		bound("p1", "n2", 3)

	code, stderr, row := runTierate(t, log.text())

	requireCounts(t, code, stderr, row, map[string]string{"tied_placements": "1", "median_top_scored_nodes": "2"})
}

func TestRun_ATieOfAnotherPluginThatTheSchedulersOwnScoreDoesNotShareIsNotCountedAsTied(t *testing.T) {
	log := (&logBuilder{}).
		scored("p1", scorer, "n1", 10).scored("p1", scorer, "n2", 8).scored("p1", scorer, "n3", 5).
		scored("p1", "TieBreakRankHigh", "n1", 0).scored("p1", "TieBreakRankHigh", "n2", 0).scored("p1", "TieBreakRankHigh", "n3", 0).
		bound("p1", "n1", 3)

	code, stderr, row := runTierate(t, log.text())

	requireCounts(t, code, stderr, row, map[string]string{"tied_placements": "0", "median_top_scored_nodes": "1"})
}

func TestRun_ScoresOfTwoPodsThatTheLogInterleavesAreCountedPerPod(t *testing.T) {
	log := (&logBuilder{}).
		scored("p1", scorer, "n1", 10).scored("p2", scorer, "n1", 7).
		scored("p1", scorer, "n2", 10).scored("p2", scorer, "n2", 7).
		scored("p1", scorer, "n3", 5).scored("p2", scorer, "n3", 3).
		bound("p1", "n1", 3).bound("p2", "n2", 3)

	code, stderr, row := runTierate(t, log.text())

	requireCounts(t, code, stderr, row, map[string]string{"placements": "2", "tied_placements": "2", "tie_rate": "1"})
}

func TestRun_APlacementWithOneNodeThatCouldHoldThePodHasNoScoreAndIsCountedAsNotTied(t *testing.T) {
	log := (&logBuilder{}).bound("p1", "n1", 1)

	code, stderr, row := runTierate(t, log.text())

	requireCounts(t, code, stderr, row, map[string]string{
		"placements": "1", "single_candidate_placements": "1", "tied_placements": "0", "tie_rate": "0", "median_top_scored_nodes": "1",
	})
}

func TestRun_TheMedianOfTheNumbersOfTopScoredNodesIsTakenOverEveryPlacementAndAveragesTheMiddleTwo(t *testing.T) {
	log := (&logBuilder{}).
		scored("p1", scorer, "n1", 9).scored("p1", scorer, "n2", 9).scored("p1", scorer, "n3", 9).bound("p1", "n1", 3).
		scored("p2", scorer, "n1", 9).scored("p2", scorer, "n2", 9).scored("p2", scorer, "n3", 4).bound("p2", "n1", 3).
		bound("p3", "n1", 1).
		scored("p4", scorer, "n1", 9).scored("p4", scorer, "n2", 4).bound("p4", "n1", 2)

	code, stderr, row := runTierate(t, log.text())

	requireCounts(t, code, stderr, row, map[string]string{
		"placements": "4", "single_candidate_placements": "1", "tied_placements": "2", "tie_rate": "0.5", "median_top_scored_nodes": "1.5",
	})
}

func TestRun_APlacementAmongSeveralNodesWithNoLineOfTheNamedPluginIsAnError(t *testing.T) {
	log := (&logBuilder{}).
		scored("p1", "TieBreakRankHigh", "n1", 0).scored("p1", "TieBreakRankHigh", "n2", 1).
		bound("p1", "n1", 2)

	code, stderr, row := runTierate(t, log.text())

	if code != 1 {
		t.Errorf("exit code = %d, want 1 (stderr: %s)", code, stderr)
	}
	for _, want := range []string{"ns/p1", scorer} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr = %q, want it to name %q", stderr, want)
		}
	}
	if row != nil {
		t.Errorf("counts were written although the log did not match the plugin: %v", row)
	}
}

func TestRun_AMissingFlagIsRefusedWithExitCode2(t *testing.T) {
	logPath := writeTempFile(t, "kube-scheduler.log", (&logBuilder{}).bound("p1", "n1", 1).text())
	outputPath := filepath.Join(t.TempDir(), "ties.csv")
	for _, missing := range []string{"log", "scorer", "output"} {
		t.Run(missing, func(t *testing.T) {
			args := map[string]string{"log": logPath, "scorer": scorer, "output": outputPath}
			delete(args, missing)
			var argv []string
			for name, value := range args {
				argv = append(argv, "--"+name+"="+value)
			}

			var stderr bytes.Buffer
			code := run(argv, &stderr)

			if code != 2 {
				t.Errorf("exit code = %d, want 2 (stderr: %s)", code, stderr.String())
			}
			if !strings.Contains(stderr.String(), "--log, --scorer and --output are required") {
				t.Errorf("stderr = %q, want it to say all three are required", stderr.String())
			}
		})
	}
}

func TestRun_ALogWithNoPlacementIsAnErrorBecauseTheRateHasNoDenominator(t *testing.T) {
	log := (&logBuilder{}).scored("p1", scorer, "n1", 10).scored("p1", scorer, "n2", 10)

	code, stderr, row := runTierate(t, log.text())

	if code != 1 {
		t.Errorf("exit code = %d, want 1 (stderr: %s)", code, stderr)
	}
	if !strings.Contains(stderr, "no placement") {
		t.Errorf("stderr = %q, want it to say the log has no placement", stderr)
	}
	if row != nil {
		t.Errorf("counts were written for a log with no placement: %v", row)
	}
}

func TestRun_ALineOfTheNamedPluginWithAScoreThatIsNotAnIntegerIsAnError(t *testing.T) {
	log := (&logBuilder{}).
		scored("p1", scorer, "n1", 10).
		raw(`I1219 04:57:09.849516   19460 schedule_one.go:794] "Plugin scored node for pod" pod="ns/p1" plugin="BestFitScore" node="n2" score=high`).
		bound("p1", "n1", 2)

	code, stderr, row := runTierate(t, log.text())

	if code != 1 {
		t.Errorf("exit code = %d, want 1 (stderr: %s)", code, stderr)
	}
	if !strings.Contains(stderr, "score=high") {
		t.Errorf("stderr = %q, want it to quote the line", stderr)
	}
	if row != nil {
		t.Errorf("counts were written for a log with a malformed score: %v", row)
	}
}

func TestRun_ALogLineLongerThanAnyBufferStillLetsThePlacementsAroundItBeCounted(t *testing.T) {
	log := (&logBuilder{}).
		scored("p1", scorer, "n1", 10).scored("p1", scorer, "n2", 10).
		raw(`I1219 04:57:09.849516   19460 other.go:1] "Something else" detail="`+strings.Repeat("x", 1<<20)+`"`).
		bound("p1", "n1", 2)

	code, stderr, row := runTierate(t, log.text())

	requireCounts(t, code, stderr, row, map[string]string{"placements": "1", "tied_placements": "1"})
}

func TestRun_AScoreOfANodeFromAnEarlierAttemptThatFailedDoesNotCountWhenThePodIsScoredAgain(t *testing.T) {
	log := (&logBuilder{}).
		attempt("p1").scored("p1", scorer, "n1", 5).scored("p1", scorer, "n2", 5).scored("p1", scorer, "n3", 10).
		attempt("p1").scored("p1", scorer, "n1", 10).scored("p1", scorer, "n2", 4).
		bound("p1", "n1", 2)

	code, stderr, row := runTierate(t, log.text())

	requireCounts(t, code, stderr, row, map[string]string{"placements": "1", "tied_placements": "0", "median_top_scored_nodes": "1"})
}

func TestRun_ASecondAttemptWhoseFirstScoredNodeWasNotScoredInTheFirstAttemptIsCountedByItsOwnScoresOnly(t *testing.T) {
	log := (&logBuilder{}).
		attempt("p1").scored("p1", scorer, "n1", 10).scored("p1", scorer, "n2", 10).
		attempt("p1").scored("p1", scorer, "n3", 10).scored("p1", scorer, "n1", 3).scored("p1", scorer, "n2", 3).
		bound("p1", "n3", 3)

	code, stderr, row := runTierate(t, log.text())

	requireCounts(t, code, stderr, row, map[string]string{"placements": "1", "tied_placements": "0", "median_top_scored_nodes": "1"})
}

func TestRun_ASecondAttemptThatScoredNoNodeOfTheFirstAttemptIsCountedByItsOwnScoresOnly(t *testing.T) {
	log := (&logBuilder{}).
		attempt("p1").scored("p1", scorer, "n1", 10).scored("p1", scorer, "n2", 10).
		attempt("p1").scored("p1", scorer, "n3", 7).scored("p1", scorer, "n4", 6).
		bound("p1", "n3", 2)

	code, stderr, row := runTierate(t, log.text())

	requireCounts(t, code, stderr, row, map[string]string{"placements": "1", "tied_placements": "0", "median_top_scored_nodes": "1"})
}

func TestRun_ALogFileThatDoesNotExistIsAnErrorThatNamesItAndWritesNothing(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "missing.log")
	outputPath := filepath.Join(t.TempDir(), "ties.csv")

	var stderr bytes.Buffer
	code := run([]string{"--log=" + logPath, "--scorer=" + scorer, "--output=" + outputPath}, &stderr)

	if code != 1 {
		t.Errorf("exit code = %d, want 1 (stderr: %s)", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), logPath) {
		t.Errorf("stderr = %q, want it to name %s", stderr.String(), logPath)
	}
	if _, err := os.Stat(outputPath); err == nil {
		t.Errorf("%s was written although the log could not be read", outputPath)
	}
}

func TestRun_AnOutputPathThatCannotBeWrittenIsAnErrorThatNamesIt(t *testing.T) {
	logPath := writeTempFile(t, "kube-scheduler.log", (&logBuilder{}).bound("p1", "n1", 1).text())
	notADirectory := writeTempFile(t, "file", "")
	outputPath := filepath.Join(notADirectory, "ties.csv")

	var stderr bytes.Buffer
	code := run([]string{"--log=" + logPath, "--scorer=" + scorer, "--output=" + outputPath}, &stderr)

	if code != 1 {
		t.Errorf("exit code = %d, want 1 (stderr: %s)", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), outputPath) && !strings.Contains(stderr.String(), notADirectory) {
		t.Errorf("stderr = %q, want it to name the output path", stderr.String())
	}
}

func TestRun_APlacementWithOneNodeThatCouldHoldThePodIsNotTiedEvenIfTheLogHasScoreLinesForIt(t *testing.T) {
	log := (&logBuilder{}).
		scored("p1", scorer, "n1", 10).scored("p1", scorer, "n2", 10).
		bound("p1", "n1", 1)

	code, stderr, row := runTierate(t, log.text())

	requireCounts(t, code, stderr, row, map[string]string{
		"placements": "1", "single_candidate_placements": "1", "tied_placements": "0", "median_top_scored_nodes": "1",
	})
}

func TestRun_ALastLineThatTheLogEndsWithoutANewlineIsStillCounted(t *testing.T) {
	log := strings.TrimRight((&logBuilder{}).
		scored("p1", scorer, "n1", 10).scored("p1", scorer, "n2", 10).
		bound("p1", "n1", 2).text(), "\n")

	code, stderr, row := runTierate(t, log)

	requireCounts(t, code, stderr, row, map[string]string{"placements": "1", "tied_placements": "1"})
}
