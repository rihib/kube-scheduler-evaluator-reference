package main

import (
	"regexp"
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

func countPlacements(logText, scorer string) placementCounts {
	var counts placementCounts
	scores := map[string]int{}
	for _, line := range strings.Split(logText, "\n") {
		switch {
		case strings.Contains(line, scoredMessage):
			fields := fieldsOf(line)
			if fields["plugin"] != scorer {
				continue
			}
			score, _ := strconv.Atoi(fields["score"])
			scores[fields["node"]] = score
		case strings.Contains(line, boundMessage):
			counts.placements++
			top := topScoredNodes(scores)
			if top > 1 {
				counts.tied++
			}
			counts.medianTopScoredNodes = float64(top)
			scores = map[string]int{}
		}
	}
	return counts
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
