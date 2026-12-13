package original

import (
	"io"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

type Line struct {
	Time          time.Time `json:"time"`
	Seq           int       `json:"seq"`
	Operation     string    `json:"operation"`
	ComponentID   string    `json:"component_id"`
	TaskID        string    `json:"task_id,omitempty"`
	State         string    `json:"state"`
	StateKey      string    `json:"state_key,omitempty"`
	Before        any       `json:"before,omitempty"`
	After         any       `json:"after,omitempty"`
	TaskImmutable any       `json:"task_immutable,omitempty"`
}

func Convert(events []definition.Event, log, snapshot io.Reader) ([]Line, error) {
	return nil, nil
}
