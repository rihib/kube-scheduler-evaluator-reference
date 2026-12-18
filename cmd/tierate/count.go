package main

import (
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

const (
	scoredMessage = `"Plugin scored node for pod"`
	boundMessage  = `"Successfully bound pod to node"`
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

func countPlacements(logText, scorer string) (placementCounts, error) {
	var counts placementCounts
	var topCounts []int
	scoresOfPod := map[string]map[string]int{}
	for _, line := range strings.Split(logText, "\n") {
		switch {
		case strings.Contains(line, scoredMessage):
			fields := fieldsOf(line)
			if fields["plugin"] != scorer {
				continue
			}
			score, err := strconv.Atoi(fields["score"])
			if err != nil {
				return placementCounts{}, fmt.Errorf("the score is not an integer in the line %q", line)
			}
			pod := fields["pod"]
			if scoresOfPod[pod] == nil {
				scoresOfPod[pod] = map[string]int{}
			}
			scoresOfPod[pod][fields["node"]] = score
		case strings.Contains(line, boundMessage):
			counts.placements++
			fields := fieldsOf(line)
			pod := fields["pod"]
			top := topScoredNodes(scoresOfPod[pod])
			if fields["feasibleNodes"] == "1" {
				counts.singleCandidate++
				top = 1
			} else if top == 0 {
				return placementCounts{}, fmt.Errorf("pod %s was placed among %s nodes but the log has no line of the plugin %s scoring a node for it", pod, fields["feasibleNodes"], scorer)
			}
			if top > 1 {
				counts.tied++
			}
			topCounts = append(topCounts, top)
			delete(scoresOfPod, pod)
		}
	}
	if counts.placements == 0 {
		return placementCounts{}, errors.New("the log has no placement (no line of a pod being bound)")
	}
	counts.medianTopScoredNodes = median(topCounts)
	return counts, nil
}

func median(values []int) float64 {
	if len(values) == 0 {
		return 0
	}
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
