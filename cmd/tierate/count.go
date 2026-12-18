package main

import "strings"

const boundMessage = `"Successfully bound pod to node"`

type placementCounts struct {
	placements           int
	singleCandidate      int
	tied                 int
	medianTopScoredNodes float64
}

func (c placementCounts) tieRate() float64 {
	return float64(c.tied) / float64(c.placements)
}

func countPlacements(logText string) placementCounts {
	counts := placementCounts{medianTopScoredNodes: 1}
	for _, line := range strings.Split(logText, "\n") {
		if strings.Contains(line, boundMessage) {
			counts.placements++
		}
	}
	return counts
}
