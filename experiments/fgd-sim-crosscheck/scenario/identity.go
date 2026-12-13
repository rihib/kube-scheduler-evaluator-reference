package scenario

import (
	"strconv"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

const (
	EnvironmentEvaluator         = "evaluator"
	EnvironmentOriginalSimulator = "original-simulator"
)

func Identity(inputID string, p Params, environment string) definition.RunIdentity {
	return definition.RunIdentity{
		InputID: inputID,
		Seed:    strconv.FormatInt(p.Seed, 10),
		Params: map[string]string{
			"environment": environment,
			"inflation":   strconv.FormatFloat(p.Inflation, 'f', -1, 64),
			"delta":       p.Delta.String(),
		},
	}
}
