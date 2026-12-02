package scenario

import (
	"errors"
	"fmt"
	"io"
	"math/rand"
	"strings"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
)

type Params struct {
	Seed          int64
	Inflation     float64
	Interval      time.Duration
	DurationScale float64
}

var ErrSubmissionNotBeforeShortestPodFinishes = errors.New("scenario: submission does not end before the shortest pod finishes")

type Summary struct{}

func Build(nodesCSV, podsCSV io.Reader, p Params) ([]definition.Event, Summary, error) {
	records, err := clusterdata.ReadNodes(nodesCSV)
	if err != nil {
		return nil, Summary{}, err
	}
	pods, err := clusterdata.ReadPods(podsCSV)
	if err != nil {
		return nil, Summary{}, err
	}
	rng := rand.New(rand.NewSource(p.Seed))
	pods = withoutPending(pods)
	rng.Shuffle(len(pods), func(i, j int) { pods[i], pods[j] = pods[j], pods[i] })

	var events []definition.Event
	var nodes []*corev1.Node
	var capacityMilli int64
	for _, n := range records {
		if n.GPUCount > 0 {
			capacityMilli += n.GPUCount * 1000
			node := alibaba.NewNode(n)
			nodes = append(nodes, node)
			events = append(events, definition.NewEvent(definition.EventTypeCreate, node, 0))
		}
	}

	for i, pod := range inflate(pods, capacityMilli, p.Inflation, rng) {
		interval := p.Interval
		if i == 0 {
			interval = 0
		}
		events = append(events, definition.NewEvent(definition.EventTypeCreate, alibaba.NewReplicaSet(pod, p.DurationScale), interval))
	}
	events = append(events, clusterdata.NodeDeleteEvents(nodes)...)
	return events, Summary{}, nil
}

func withoutPending(pods []clusterdata.PodRecord) []clusterdata.PodRecord {
	var kept []clusterdata.PodRecord
	for _, p := range pods {
		if !strings.EqualFold(p.Phase, "Pending") {
			kept = append(kept, p)
		}
	}
	return kept
}

func gpuRequestMilli(p clusterdata.PodRecord) int64 {
	return p.GPUMilli * p.GPUCount
}

func inflate(pods []clusterdata.PodRecord, capacityMilli int64, inflation float64, rng *rand.Rand) []clusterdata.PodRecord {
	limit := float64(capacityMilli) * inflation
	total := int64(0)
	for _, p := range pods {
		total += gpuRequestMilli(p)
	}
	result := append([]clusterdata.PodRecord(nil), pods...)
	for copies := 1; ; copies++ {
		picked := pods[rng.Intn(len(pods))]
		if float64(total+gpuRequestMilli(picked)) > limit {
			return result
		}
		total += gpuRequestMilli(picked)
		picked.Name = fmt.Sprintf("%s-copy-%d", picked.Name, copies)
		result = append(result, picked)
	}
}
