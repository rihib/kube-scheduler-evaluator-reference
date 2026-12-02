package scenario

import (
	"io"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

type Params struct {
	Seed          int64
	Inflation     float64
	Interval      time.Duration
	DurationScale float64
}

type Summary struct{}

func Build(nodesCSV, podsCSV io.Reader, p Params) ([]definition.Event, Summary, error) {
	records, err := clusterdata.ReadNodes(nodesCSV)
	if err != nil {
		return nil, Summary{}, err
	}
	var events []definition.Event
	for _, n := range records {
		if n.GPUCount > 0 {
			events = append(events, definition.NewEvent(definition.EventTypeCreate, alibaba.NewNode(n), 0))
		}
	}
	return events, Summary{}, nil
}
