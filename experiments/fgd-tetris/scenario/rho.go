package scenario

import (
	"fmt"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
)

// ResourceRho is the load factor (rho,
// definition A) for each of the three resources rho is computed over, and
// their maximum, which is rho itself.
type ResourceRho struct {
	CPUMilli  float64
	MemoryMiB float64
	GPU       float64
}

// Max is rho itself: the maximum of the three resources' ratios.
func (r ResourceRho) Max() float64 {
	return max(r.CPUMilli, r.MemoryMiB, r.GPU)
}

// resourceTotals holds a quantity (a demand or a capacity) for each of the
// three resources rho is computed over. gpu is in units of whole GPUs
// (fractional for demand, since the GPU share request is used
// uncapped; whole-number for node capacity, since a node has an
// integer GPU count).
type resourceTotals struct {
	cpuMilli  float64
	memoryMiB float64
	gpu       float64
}

// submissionPeriodBounds is the earliest and latest creation_time among
// pods, the observation window rho's definition A measures each pod's
// overlap against.
func submissionPeriodBounds(pods []clusterdata.PodRecord) (start, end int64) {
	if len(pods) == 0 {
		return 0, 0
	}
	start, end = pods[0].CreationTime, pods[0].CreationTime
	for _, p := range pods[1:] {
		if p.CreationTime < start {
			start = p.CreationTime
		}
		if p.CreationTime > end {
			end = p.CreationTime
		}
	}
	return start, end
}

// demandAtMultiplier sums, for each resource, the request times the
// overlap between a pod's run (from its creation_time, scaled by
// multiplier the same way podEvents scales submission
// gaps, to creation_time+duration) and the submission period [periodStart,
// periodStart+periodBeforeScaling*multiplier) (rho's definition: demand
// weighted by overlap with the submission period). A pod's distance from
// periodStart (its creation_time minus periodStart) scales by multiplier the same way its submission gap to the
// previous pod does, so its scaled position is periodStart +
// (creation_time-periodStart)*multiplier; the period's end scales the same
// way. Writing gap = periodBeforeScaling - (creation_time-periodStart) (how
// far, in unscaled seconds, the pod's creation_time is from the
// unscaled period's end), the scaled overlap is gap*multiplier, clamped to
// [0, duration].
func demandAtMultiplier(pods []clusterdata.PodRecord, periodStart int64, periodBeforeScaling, multiplier float64) resourceTotals {
	var t resourceTotals
	for _, p := range pods {
		gap := periodBeforeScaling - float64(p.CreationTime-periodStart)
		duration := float64(p.DeletionTime - p.ScheduledTime)

		overlap := gap * multiplier
		if overlap < 0 {
			overlap = 0
		}
		if overlap > duration {
			overlap = duration
		}

		effectiveGPU := float64(p.GPUCount) * float64(p.GPUMilli) / 1000.0

		t.cpuMilli += float64(p.CPUMilli) * overlap
		t.memoryMiB += float64(p.MemoryMiB) * overlap
		t.gpu += effectiveGPU * overlap
	}
	return t
}

// nodeCapacityTotals sums the capacity of every node for each resource.
func nodeCapacityTotals(nodes []clusterdata.NodeRecord) resourceTotals {
	var t resourceTotals
	for _, n := range nodes {
		t.cpuMilli += float64(n.CPUMilli)
		t.memoryMiB += float64(n.MemoryMiB)
		t.gpu += float64(n.GPUCount)
	}
	return t
}

// rhoPerResource is each resource's ratio of demand to (capacity *
// periodSeconds): the load factor rho is computed over, before taking
// their maximum. A resource with no capacity across any node is left at 0
// rather than dividing by zero, the same way a resource nobody uses
// contributes 0 demand.
func rhoPerResource(demand, capacity resourceTotals, periodSeconds float64) ResourceRho {
	if periodSeconds <= 0 {
		return ResourceRho{}
	}
	var r ResourceRho
	if capacity.cpuMilli > 0 {
		r.CPUMilli = demand.cpuMilli / (capacity.cpuMilli * periodSeconds)
	}
	if capacity.memoryMiB > 0 {
		r.MemoryMiB = demand.memoryMiB / (capacity.memoryMiB * periodSeconds)
	}
	if capacity.gpu > 0 {
		r.GPU = demand.gpu / (capacity.gpu * periodSeconds)
	}
	return r
}

// rhoAtMultiplier is rho (the maximum of the three resources' ratios) after
// scaling submission gaps by multiplier.
func rhoAtMultiplier(pods []clusterdata.PodRecord, capacity resourceTotals, periodStart int64, periodBeforeScaling, multiplier float64) float64 {
	periodSeconds := periodBeforeScaling * multiplier
	if periodSeconds <= 0 {
		return 0
	}
	demand := demandAtMultiplier(pods, periodStart, periodBeforeScaling, multiplier)
	return rhoPerResource(demand, capacity, periodSeconds).Max()
}

// findMultiplier binary-searches for the multiplier that scales submission
// gaps so that rhoAtMultiplier equals targetRho. Definition A's overlap
// clamps a pod's demand contribution to its duration, so (unlike a formula
// without that clamp) rho is not simply proportional to 1/multiplier:
// shrinking the gaps compresses the period, but it cannot raise a pod's
// contribution past its own duration, so rho approaches a ceiling as
// multiplier shrinks towards 0 instead of growing without bound. This is
// the same ceiling that caps the full 1213-node cluster's GPU rho at 0.094
// no matter how far submission intervals are compressed; shrinking the
// cluster is what raises the ceiling enough to reach targetRho.
func findMultiplier(pods []clusterdata.PodRecord, capacity resourceTotals, periodStart int64, periodBeforeScaling, targetRho float64) (float64, error) {
	const (
		lowMultiplier = 1e-9
		maxHigh       = 1e18
		iterations    = 200
	)

	rhoAtLow := rhoAtMultiplier(pods, capacity, periodStart, periodBeforeScaling, lowMultiplier)
	if rhoAtLow < targetRho {
		return 0, fmt.Errorf("scenario: target rho %v is unreachable; even at the shortest reachable submission period, rho is only %v", targetRho, rhoAtLow)
	}

	low, high := lowMultiplier, 1.0
	for rhoAtMultiplier(pods, capacity, periodStart, periodBeforeScaling, high) > targetRho {
		high *= 2
		if high > maxHigh {
			return 0, fmt.Errorf("scenario: could not find a multiplier reaching target rho %v", targetRho)
		}
	}

	for i := 0; i < iterations; i++ {
		mid := (low + high) / 2
		if rhoAtMultiplier(pods, capacity, periodStart, periodBeforeScaling, mid) > targetRho {
			low = mid
		} else {
			high = mid
		}
	}

	return (low + high) / 2, nil
}
