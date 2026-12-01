package scenario

import (
	"path/filepath"
	"strconv"
	"strings"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

// InputID is the identifier of the input a run is given: the name of the pod list's
// CSV file, without its extension.
func InputID(podsPath string) string {
	return strings.TrimSuffix(filepath.Base(podsPath), ".csv")
}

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
