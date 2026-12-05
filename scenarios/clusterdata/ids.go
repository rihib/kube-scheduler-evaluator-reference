package clusterdata

import (
	"fmt"
	"strconv"
	"strings"
)

const openbTraceName = "openb"

// IDPart writes v so that it can be part of an evaluator scenario ID.
func IDPart(v float64) string {
	label := strconv.FormatFloat(v, 'f', -1, 64)
	label = strings.ReplaceAll(label, "-", "neg")
	return strings.ReplaceAll(label, ".", "p")
}

// OpenbInputID is InputID for a pod list that has to be an openb trace file.
func OpenbInputID(podsPath string) (string, error) {
	inputID := InputID(podsPath)
	if !strings.HasPrefix(inputID, openbTraceName) {
		return "", fmt.Errorf("--pods file name %q does not start with the %s trace name; this command only supports the %s trace", inputID, openbTraceName, openbTraceName)
	}
	return inputID, nil
}
