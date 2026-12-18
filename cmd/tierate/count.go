package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

const (
	scoredMessage  = `"Plugin scored node for pod"`
	attemptMessage = `"Attempting to schedule pod"`
	boundMessage   = `"Successfully bound pod to node"`
)

var fieldPattern = regexp.MustCompile(`(\w+)=("(?:[^"\\]|\\.)*"|\S+)`)

type placementCounts struct {
	placements           int
	singleCandidate      int
	tied                 int
	medianTopScoredNodes float64
}

func (c placementCounts) tieRate() float64 {
	return float64(c.tied) / float64(c.placements)
}

func fieldsOf(line string) map[string]string {
	fields := map[string]string{}
	for _, m := range fieldPattern.FindAllStringSubmatch(line, -1) {
		value := m[2]
		if unquoted, err := strconv.Unquote(value); err == nil {
			value = unquoted
		}
		fields[m[1]] = value
	}
	return fields
}

type tally struct {
	scorer      string
	counts      placementCounts
	topCounts   []int
	scoresOfPod map[string]map[string]int
}

func countPlacements(log io.Reader, scorer string) (placementCounts, error) {
	t := &tally{scorer: scorer, scoresOfPod: map[string]map[string]int{}}
	reader := bufio.NewReader(log)
	for {
		line, err := reader.ReadString('\n')
		if addErr := t.add(line); addErr != nil {
			return placementCounts{}, addErr
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return placementCounts{}, fmt.Errorf("failed to read the log: %w", err)
		}
	}
	if t.counts.placements == 0 {
		return placementCounts{}, errors.New("the log has no placement (no line of a pod being bound)")
	}
	t.counts.medianTopScoredNodes = median(t.topCounts)
	return t.counts, nil
}

func (t *tally) add(line string) error {
	switch {
	case strings.Contains(line, scoredMessage):
		fields := fieldsOf(line)
		if fields["plugin"] != t.scorer {
			return nil
		}
		score, err := strconv.Atoi(fields["score"])
		if err != nil {
			return fmt.Errorf("the score is not an integer in the line %q", strings.TrimRight(line, "\n"))
		}
		pod := fields["pod"]
		if t.scoresOfPod[pod] == nil {
			t.scoresOfPod[pod] = map[string]int{}
		}
		t.scoresOfPod[pod][fields["node"]] = score
	case strings.Contains(line, attemptMessage):
		delete(t.scoresOfPod, fieldsOf(line)["pod"])
	case strings.Contains(line, boundMessage):
		t.counts.placements++
		fields := fieldsOf(line)
		pod := fields["pod"]
		top := topScoredNodes(t.scoresOfPod[pod])
		if fields["feasibleNodes"] == "1" {
			t.counts.singleCandidate++
			top = 1
		} else if top == 0 {
			return fmt.Errorf("pod %s was placed among %s nodes but the log has no line of the plugin %s scoring a node for it", pod, fields["feasibleNodes"], t.scorer)
		}
		if top > 1 {
			t.counts.tied++
		}
		t.topCounts = append(t.topCounts, top)
		delete(t.scoresOfPod, pod)
	}
	return nil
}

func median(values []int) float64 {
	sorted := append([]int(nil), values...)
	sort.Ints(sorted)
	middle := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return float64(sorted[middle])
	}
	return float64(sorted[middle-1]+sorted[middle]) / 2
}

func topScoredNodes(scores map[string]int) int {
	highest, count := 0, 0
	for _, score := range scores {
		switch {
		case count == 0 || score > highest:
			highest, count = score, 1
		case score == highest:
			count++
		}
	}
	return count
}
