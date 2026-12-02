package scenario

import (
	"io"
	"time"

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
	return nil, Summary{}, nil
}
