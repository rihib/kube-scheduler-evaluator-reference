package scenario

import (
	"strconv"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

// Identity returns what a record's first line says about the input version that
// Build makes from these arguments.
func Identity(inputID string, seed int64, rho, shrink float64) definition.RunIdentity {
	return definition.RunIdentity{
		InputID: inputID,
		Seed:    strconv.FormatInt(seed, 10),
		Params: map[string]string{
			"rho":    strconv.FormatFloat(rho, 'f', -1, 64),
			"shrink": strconv.FormatFloat(shrink, 'f', -1, 64),
		},
	}
}
