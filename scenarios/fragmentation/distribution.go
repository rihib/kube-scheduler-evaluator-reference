package fragmentation

import "sort"

// cumulativeShareThreshold is the share of all Pods FGD's classes must cover: the most
// frequent classes are used until their cumulative share reaches 95%.
const cumulativeShareThreshold = 0.95

// BuildDistribution computes FGD's arrival task distribution from one run's Pods:
// requests are grouped into classes by equality (a Request is CPU, the share of each
// GPU, the number of GPUs and the GPU model, not memory); classes are kept, most frequent
// first, until their cumulative share of all requests reaches
// cumulativeShareThreshold; each kept class's Weight is its own share of the kept
// requests only (not of all requests), so a Distribution's weights always sum to 1.
func BuildDistribution(requests []Request) Distribution {
	if len(requests) == 0 {
		return nil
	}

	counts := make(map[Request]int)
	for _, r := range requests {
		counts[r]++
	}

	classes := make([]Request, 0, len(counts))
	for r := range counts {
		classes = append(classes, r)
	}
	// Ties (equal counts) are broken by comparing the Request's fields, so the
	// result does not depend on map iteration order (which Go randomizes).
	sort.Slice(classes, func(i, j int) bool {
		if counts[classes[i]] != counts[classes[j]] {
			return counts[classes[i]] > counts[classes[j]]
		}
		return requestLess(classes[i], classes[j])
	})

	total := len(requests)
	cumulative := 0
	kept := classes[:0:0]
	for _, r := range classes {
		kept = append(kept, r)
		cumulative += counts[r]
		if float64(cumulative)/float64(total) >= cumulativeShareThreshold {
			break
		}
	}

	keptTotal := 0
	for _, r := range kept {
		keptTotal += counts[r]
	}
	dist := make(Distribution, 0, len(kept))
	for _, r := range kept {
		dist = append(dist, ClassWeight{Request: r, Weight: float64(counts[r]) / float64(keptTotal)})
	}
	return dist
}

// requestLess orders two Requests deterministically, comparing fields in declaration
// order, so BuildDistribution's output does not depend on map iteration order when two
// classes have the same count.
func requestLess(a, b Request) bool {
	if a.MilliCPU != b.MilliCPU {
		return a.MilliCPU < b.MilliCPU
	}
	if a.MilliGPU != b.MilliGPU {
		return a.MilliGPU < b.MilliGPU
	}
	if a.GPUCount != b.GPUCount {
		return a.GPUCount < b.GPUCount
	}
	return a.GPUType < b.GPUType
}
