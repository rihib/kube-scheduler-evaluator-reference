package scenario

import (
	"path/filepath"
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
	return definition.RunIdentity{}
}
