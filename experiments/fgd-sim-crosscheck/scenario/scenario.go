package scenario

import (
	"io"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

type Params struct {
	Seed      int64
	Inflation float64
	Delta     time.Duration
}

func Build(nodesYAML, podsYAML io.Reader, p Params) ([]definition.Event, error) {
	return nil, nil
}
